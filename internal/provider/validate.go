// Copyright (C) 2026 The OpenEverest Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-percona-postgresql/definition/backupclasses/pg"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
)

// Validate checks the rules about the Instance alone. The runtime runs it once
// the Instance matches the topologies, components, versions and parameter
// schemas the Provider declares.
func (p *Provider) Validate(in controller.ValidationInput) controller.ValidationResult {
	spec := &in.Provider.Spec
	instance := in.Instance
	componentsPath := field.NewPath("spec", "components")

	var errs field.ErrorList
	var warnings []string
	bundle := map[string]string{}
	if name := controller.EffectiveVersionBundleName(spec, instance); name != "" {
		resolved, err := controller.ResolveVersionBundle(spec, name)
		if err != nil {
			errs = append(errs, field.Invalid(field.NewPath("spec", "version"), name, err.Error()))
		} else {
			bundle = resolved.Components
		}
	}

	enginePath := componentsPath.Key(common.ComponentEngine)
	if engine, ok := instance.Spec.Components[common.ComponentEngine]; !ok {
		errs = append(errs, field.Required(enginePath, ""))
	} else {
		// Unset replicas get defaultEngineReplicas.
		if engine.Replicas != nil && *engine.Replicas < 1 {
			errs = append(errs, field.Invalid(enginePath.Child("replicas"), *engine.Replicas, "must be at least 1"))
		}
		sizeErrs, sizeWarnings := validateEngineStorageSize(enginePath.Child("storage", "size"), in, engine)
		errs = append(errs, sizeErrs...)
		warnings = append(warnings, sizeWarnings...)
		errs = append(errs, validateResources(enginePath.Child("resources"), engine.Resources, true)...)
		errs = append(errs, validateImage(spec, enginePath, common.ComponentEngine, engine, bundle, componentTypePostgreSQL)...)
		if err := validateEngineConfiguration(engine); err != nil {
			errs = append(errs, field.Invalid(
				enginePath.Child("parameters", "configuration"), field.OmitValueType{}, err.Error(),
			))
		}
		if err := validateStorageReclaimPolicy(engine); err != nil {
			errs = append(errs, field.Invalid(
				enginePath.Child("parameters", "storageReclaimPolicy"), field.OmitValueType{}, err.Error(),
			))
		}
		if err := validateEngineHBA(engine); err != nil {
			errs = append(errs, field.Invalid(
				enginePath.Child("parameters", "pgHBA"), field.OmitValueType{}, err.Error(),
			))
		}
		if enabled, err := logCollectorEnabled(engine); err == nil && enabled != nil && *enabled &&
			controller.GetDefaultImage(spec, componentTypeFluentBit) == "" {
			errs = append(errs, field.Invalid(
				enginePath.Child("parameters", "logCollector", "enabled"), true,
				"the provider's catalog has no default "+componentTypeFluentBit+" image",
			))
		}
		if err := validateSpreadConstraints(engine.SchedulingPolicy); err != nil {
			errs = append(errs, field.Invalid(
				enginePath.Child("schedulingPolicy", "topologySpreadConstraints"), field.OmitValueType{}, err.Error(),
			))
		}
		engineVersion := engine.Version
		if engineVersion == "" {
			engineVersion = bundle[common.ComponentEngine]
		}
		if err := validateEngineGIS(spec, engine, engineVersion); err != nil {
			errs = append(errs, field.Invalid(
				enginePath.Child("parameters", "gis", "enabled"), true, err.Error(),
			))
		}
	}

	proxyPath := componentsPath.Key(common.ComponentProxy)
	if proxy, ok := instance.Spec.Components[common.ComponentProxy]; !ok {
		errs = append(errs, field.Required(proxyPath, ""))
	} else {
		// Unset replicas get defaultProxyReplicas; 0 turns PGBouncer off.
		if proxy.Replicas != nil && *proxy.Replicas < 0 {
			errs = append(errs, field.Invalid(proxyPath.Child("replicas"), *proxy.Replicas, "must not be negative"))
		}
		errs = append(errs, validateResources(proxyPath.Child("resources"), proxy.Resources, false)...)
		errs = append(errs, validateImage(spec, proxyPath, common.ComponentProxy, proxy, bundle, componentTypePGBouncer)...)
		if err := validateProxyConfiguration(proxy); err != nil {
			errs = append(errs, field.Invalid(
				proxyPath.Child("parameters", "configuration"), field.OmitValueType{}, err.Error(),
			))
		}
	}

	if controller.GetDefaultImage(spec, componentTypePGBackRest) == "" {
		errs = append(errs, field.InternalError(field.NewPath("spec"),
			errors.New("the provider's catalog has no default pgbackrest image"),
		))
	}

	tls, err := tlsParameters(instance)
	if err != nil {
		errs = append(errs, field.Invalid(
			field.NewPath("spec", "parameters", "tls"), field.OmitValueType{}, err.Error(),
		))
	} else {
		errs = append(errs, validateTLSParameters(tls, field.NewPath("spec", "parameters", "tls"))...)
	}

	errs = append(errs, validateBackupSchedules(instance)...)

	return controller.ValidationResult{Errors: errs, Warnings: warnings}
}

// validateBackupSchedules checks the schedules of each backup storage:
//   - each schedule's Name must be unique across the whole Instance (it
//     becomes Backup.spec.scheduleName on mirrored Backup CRs); it is a
//     free-form user-facing identifier, not a backup type.
//   - each schedule's Parameters must decode against the "pg" BackupClass's
//     PgBackupConfig (no undeclared fields, a known type if set); its
//     effective backup type (Parameters.type, default full) is what
//     buildPGBackRestSchedules maps to the matching pgBackRest scheduler
//     slot.
//   - at most one enabled schedule per effective type per storage, since
//     pgBackRest's scheduler config has only one slot per type (Full/
//     Differential/Incremental); a second one would silently overwrite the
//     first.
//   - a schedule whose effective type is "diff" cannot use time-based
//     retention; pgBackRest only supports count retention for differential
//     backups (checked again at Sync time in applyRetentionConfig, but
//     surfacing it here fails fast).
func validateBackupSchedules(instance *corev1alpha1.Instance) field.ErrorList {
	backup := instance.Spec.Backup
	if backup == nil {
		return nil
	}
	var errs field.ErrorList
	storagesPath := field.NewPath("spec", "backup", "storages")
	seenNames := map[string]bool{}
	for i, storage := range backup.Storages {
		schedulesPath := storagesPath.Index(i).Child("schedules")
		seenTypes := map[pg.PgBackupType]bool{}
		for j, schedule := range storage.Schedules {
			path := schedulesPath.Index(j)

			if seenNames[schedule.Name] {
				errs = append(errs, field.Duplicate(path.Child("name"), schedule.Name))
			}
			seenNames[schedule.Name] = true

			cfg, err := parseBackupParameters(schedule.Parameters)
			if err != nil {
				errs = append(errs, field.Invalid(path.Child("parameters"), field.OmitValueType{}, err.Error()))
				continue
			}
			backupType := backupTypeOf(cfg)

			if schedule.Enabled {
				if seenTypes[backupType] {
					errs = append(errs, field.Invalid(path.Child("parameters", "type"), backupType,
						fmt.Sprintf("another enabled schedule on this storage already runs %q backups; "+
							"the PG operator supports only one schedule per backup type per storage", backupType),
					))
				}
				seenTypes[backupType] = true
			}

			if backupType == pg.PgBackupTypeDiff && schedule.Retention != nil &&
				schedule.Retention.Type != corev1alpha1.BackupScheduleRetentionTypeCount {
				errs = append(errs, field.NotSupported(path.Child("retention", "type"), schedule.Retention.Type,
					[]corev1alpha1.BackupScheduleRetentionType{corev1alpha1.BackupScheduleRetentionTypeCount},
				))
			}
		}
	}
	return errs
}

// validateEngineStorageSize requires the engine to set its volume size:
// capacity is never defaulted (spec 015, D-7).
//
// Legacy path: an Instance stored before the size was required is not
// rejected, so that an upgrade stalls nothing and the Instance stays Ready.
// That is an update of an Instance that had no size, and the runtime's check
// of the stored Instance at reconcile, which passes no old object but a
// resourceVersion. Such an Instance gets a warning instead, which the runtime
// records as a Warning Event at reconcile, and Sync keeps its volumes at
// their size (legacyStorageSize). Removing a size is still rejected. Remove
// the path with legacyEngineStorage.
//
// TODO: after the core bump (pg#164), drop the reconcile skip and rely on
// core's reconcile ratchet (openeverest/openeverest#4099), which reports a
// non-blocking SpecOutdated notice for a stored Instance that fails a newer
// rule.
func validateEngineStorageSize(path *field.Path, in controller.ValidationInput, engine corev1alpha1.ComponentSpec) (field.ErrorList, []string) {
	if hasEngineStorageSize(engine) {
		return nil, nil
	}
	legacy := in.Old == nil && in.Instance.ResourceVersion != ""
	if in.Old != nil {
		old, ok := in.Old.Spec.Components[common.ComponentEngine]
		legacy = ok && !hasEngineStorageSize(old)
	}
	if legacy {
		return nil, []string{"StorageSizeRequired: " + path.String() + " is not set: the volumes keep the size they have (" + legacyEngineStorage +
			" unless it was changed on the cluster). Write that size into the Instance: it has no default, and a new Instance must set it"}
	}
	return field.ErrorList{field.Required(path,
		"set the size of the PostgreSQL data volumes, for example 25Gi; it has no default")}, nil
}

// validateResources checks a component's resources. Absent resources and
// resources: {} both mean no requests or limits. A set group must carry a
// memory limit for PostgreSQL (requireMemoryLimit); a CPU limit is never
// required. No request may exceed its limit, which Kubernetes would reject
// only when it creates the pods.
func validateResources(path *field.Path, res *corev1.ResourceRequirements, requireMemoryLimit bool) field.ErrorList {
	if res == nil || (len(res.Limits) == 0 && len(res.Requests) == 0) {
		return nil
	}
	var errs field.ErrorList
	if _, ok := res.Limits[corev1.ResourceMemory]; requireMemoryLimit && !ok {
		errs = append(errs, field.Required(path.Child("limits", string(corev1.ResourceMemory)),
			"a memory limit is required whenever resources is set; "+
				"leave resources out to run without requests or limits"))
	}
	for _, name := range slices.Sorted(maps.Keys(res.Requests)) {
		request := res.Requests[name]
		if limit, ok := res.Limits[name]; ok && request.Cmp(limit) > 0 {
			errs = append(errs, field.Invalid(path.Child("requests", string(name)), request.String(),
				"must be less than or equal to the "+string(name)+" limit "+limit.String()))
		}
	}
	return errs
}

// validateImage checks that the component's image can be resolved: from its
// image, from its version or the version bundle's, or from the catalog's
// default for componentType.
func validateImage(
	spec *corev1alpha1.ProviderSpec,
	path *field.Path,
	name string,
	component corev1alpha1.ComponentSpec,
	bundle map[string]string,
	componentType string,
) field.ErrorList {
	if component.Image != "" {
		return nil
	}
	if component.Version != "" {
		if controller.GetImageForVersion(spec, name, component.Version) == "" {
			return field.ErrorList{field.Invalid(path.Child("version"), component.Version,
				"the provider's catalog has no image for this version; set image",
			)}
		}
		return nil
	}
	if bundle[name] == "" && controller.GetDefaultImage(spec, componentType) == "" {
		return field.ErrorList{field.Required(path.Child("version"),
			"the provider's catalog has no default "+componentType+" image; set version or image",
		)}
	}
	return nil
}
