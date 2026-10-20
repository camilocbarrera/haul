-- One row per Pokémon type, with how many Pokémon carry it and how heavy they
-- are. A model reads synced tables with source() and other models with ref();
-- a sync rebuilds the models that read its tables.
--
-- column type_name: The type, as PokéAPI names it.
-- column pokemon: Pokémon that have this type, in either slot.
-- column primary_for: Pokémon whose first type this is.
-- column avg_weight_kg: Mean weight of those Pokémon.
-- column heaviest: The heaviest Pokémon of this type.
SELECT
  t."type" ->> '$.name'            AS type_name,
  count(*)                         AS pokemon,
  count(*) FILTER (WHERE t.slot = 1) AS primary_for,
  round(avg(p.weight) / 10.0, 1)   AS avg_weight_kg,
  max_by(p.name, p.weight)         AS heaviest
FROM {{ source('pokeapi', 'pokemon_types') }} t
JOIN {{ source('pokeapi', 'pokemon') }} p
  ON p.id = t.pokemon_id
 AND p._haul_deleted IS NOT TRUE
WHERE t._haul_deleted IS NOT TRUE
GROUP BY type_name
