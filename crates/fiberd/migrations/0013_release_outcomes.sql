BEGIN IMMEDIATE;

ALTER TABLE deployment_releases
    ADD COLUMN activation_outcome TEXT
        CHECK (
            activation_outcome IS NULL
            OR activation_outcome IN ('pending', 'activated', 'failed')
        );

ALTER TABLE deployment_releases ADD COLUMN activation_error TEXT;

-- Reconstruct only the outcomes still represented by the v12 status pointers.
-- Older releases have no durable outcome and remain unknown (NULL).
UPDATE deployment_releases
SET activation_outcome = CASE
        WHEN id = (SELECT desired_id FROM deployment_status WHERE singleton = 1)
             AND (SELECT activation_error FROM deployment_status WHERE singleton = 1)
                 IS NOT NULL
            THEN 'failed'
        WHEN id = (SELECT desired_id FROM deployment_status WHERE singleton = 1)
             AND id = (SELECT serving_id FROM deployment_status WHERE singleton = 1)
            THEN 'activated'
        WHEN id = (SELECT desired_id FROM deployment_status WHERE singleton = 1)
            THEN 'pending'
        WHEN id = (SELECT serving_id FROM deployment_status WHERE singleton = 1)
            THEN 'activated'
        ELSE NULL
    END,
    activation_error = CASE
        WHEN id = (SELECT desired_id FROM deployment_status WHERE singleton = 1)
            THEN (SELECT activation_error FROM deployment_status WHERE singleton = 1)
        ELSE NULL
    END
WHERE id IN (
    SELECT desired_id FROM deployment_status WHERE singleton = 1
    UNION
    SELECT serving_id FROM deployment_status WHERE singleton = 1
);

PRAGMA user_version = 13;

COMMIT;
