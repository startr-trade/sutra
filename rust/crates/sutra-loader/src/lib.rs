//! The `.sutra` format owner — three layers, one crate, shared by the CLI and the
//! engine:
//!
//! 1. **Authoring input** ([`package`]): the STANDALONE deployment-package
//!    directory — an archive-layout mirror plus a minimal `package.yaml`
//!    (schema in the [`package`] module docs). [`lint_dir`] validates one,
//!    [`assemble_dir`] seals one into exactly one `.sutra`. No overlay tree, no
//!    inheritance, no sharing mechanism; tenant is just a label. The `.sutra` archive is
//!    the ONE deployment model, in and out — there is no resource-tree source.
//!    [`overlay`] adds the AUTHORING-time convenience of composing several layered
//!    directories (one shared folder plus per-variant overlays) into that one standalone
//!    directory before the scan; the sealed archive is indistinguishable from one sealed
//!    out of a hand-merged directory.
//! 2. **Package/lint library** ([`package`], [`lint`]) — the fail-closed package-time
//!    validation suite (ONE code path for `sutra lint`, `sutra package` and the archive
//!    reader) and the deterministic archive assembler.
//! 3. **Archive format** ([`archive`]) — the deterministic `.sutra` container, the
//!    `manifest.yaml` schema, the content-addressed deploymentId
//!    (`dep-<first 24 hex of sha256(manifest bytes)>`), and the verifying reader
//!    whose output keeps the [`LoadedDeployment`] shape the engine assembly consumes.
//!
//! The [`scanner`] module holds the shared loaded-deployment model
//! ([`LoadedDeployment`] / [`LoadedArtifact`] / [`LoadedProcessFile`]) and the filesystem
//! helpers the archive reader and the package-directory scanner both build on.
#![forbid(unsafe_code)]

pub mod archive;
pub mod codec_refs;
pub mod coverage;
pub mod ddl;
pub mod error;
pub mod layer_stack;
pub mod lint;
pub mod overlay;
pub mod package;
pub mod properties;
pub mod scanner;
pub mod selector;

pub use archive::{
    deployment_from_entries, deployment_id_of_manifest, read_archive, read_archive_expecting,
    read_archive_file, write_archive, ArchiveManifest, ArtifactEntry, LoadedArchive, ManifestAudit,
};
pub use codec_refs::{codec_references, structure_schema_bundle};
pub use coverage::{
    parse_requirements_map, BusinessCorrelation, CoverageFile, CoverageRoute, Hop, RequirementsMap,
    RouteRequirements, DEFAULT_ROUTE_WEIGHT, REQUIREMENTS_MAP_FILE,
};
pub use error::LoaderError;
pub use layer_stack::{
    assemble_stack, compose_stack, lint_stack, LayerStack, StackLayer, StackOverride, StackRemoval,
    StackResolution,
};
pub use lint::{
    deployment_send_faults, unrecognised_dedup_keys, LintDiagnostic, LintReport, LintSeverity,
    UnrecognisedDedupKey,
};
pub use overlay::{
    assemble_dir_with_overlays, compose_overlays, lint_dir_with_overlays, ComposedPackage,
};
pub use package::{
    assemble_dir, lint_dir, CompiledSchemaEmitter, PackageConfig, PackageError, PackageOptions,
    PackageOutcome, PackagedArchive, PACKAGE_FILE_NAME,
};
pub use scanner::{LoadedArtifact, LoadedDeployment, LoadedProcessFile};
pub use selector::{
    analyse, cubes_disjoint, meet, pred_disjoint, Analysis, Constraint, Cube, Disjointness, Lit,
};
pub use sutra_executor::deployment::DeploymentId;
