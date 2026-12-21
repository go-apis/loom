# Project loading

Use `Load` for service schemas and `ForGeneration` for Go generation.
The latter runs an optional preflight on the raw configuration before
reading go.mod or schema sources. It uses absolute input paths to distinguish
shared disk schemas from logical filenames supplied to the generator.
`ReadConfig` and `LoadSchema` are separate for callers that need different
error handling (graph's directory fallback and migration's redacted errors).

Do not use the general disk loader for diagnostics. Pass already bounded
configuration bytes to `DiagnosticConfig` and keep all reads inside the
selected root. Diagnostics requires known fields and one YAML document;
normal generation remains permissive about extra fields.
