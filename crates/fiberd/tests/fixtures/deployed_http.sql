INSERT INTO namespaces (id, name) VALUES
    ('alpha', 'Alpha Team'), ('beta', 'Beta Team'), ('empty', 'No Routes Yet');

INSERT INTO namespace_environment (namespace_id, name, value) VALUES
    ('alpha', 'LABEL', 'first'),
    ('beta', 'LABEL', 'second'),
    ('beta', 'BETA_ONLY', 'private to beta');

INSERT INTO http_workflows (
    namespace_id, workflow_id, revision, route_path,
    component_path, working_directory, database_path
) VALUES
    ('alpha', 'echo', 'v1', '/alpha', '/alpha/echo.wasm', '/alpha/files', '/alpha/workflow.sqlite'),
    ('beta', 'echo', 'v1', '/beta', '/beta/echo.wasm', '/beta/files', '/beta/workflow.sqlite');
