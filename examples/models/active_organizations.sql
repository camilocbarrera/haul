-- One row per organization that called the API, with how much it called and
-- when it last did. A model reads synced tables with source() and other models
-- with ref(); a sync rebuilds the models that read its tables.
--
-- column organization_id: The organization the calls came from.
-- column calls: Calls in the request log.
-- column last_called_at: The most recent call (UTC).
SELECT
  organization_clerk_id AS organization_id,
  count(*) AS calls,
  max(created_at) AS last_called_at
FROM {{ source('platform', 'public.requests') }}
WHERE _haul_deleted IS NOT TRUE
GROUP BY organization_clerk_id
