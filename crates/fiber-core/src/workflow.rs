/// A workflow's identity and display name, independent of its deployment.
pub struct Workflow {
    /// Stable workflow identifier.
    pub id: String,
    /// Human-readable workflow name.
    pub name: String,
}
