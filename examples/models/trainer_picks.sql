-- One row per trainer in data/trainers.csv, with the Pokémon they picked and
-- what haul knows about it from the API. A file and an API join like any two
-- tables once both have landed.
--
-- column trainer: The trainer, from the roster file.
-- column region: Region they are from.
-- column debut_year: Year that region's first game shipped.
-- column pokemon: The Pokémon they picked.
-- column weight_kg: Its weight.
-- column primary_type: Its first type.
-- column type_pokemon: How many Pokémon share that type.
-- column known: False when the pick is not a Pokémon the API returned.
SELECT
  t.trainer,
  t.region,
  r.debut_year,
  t.favourite                                   AS pokemon,
  round(p.weight / 10.0, 1)                     AS weight_kg,
  first.type_name                               AS primary_type,
  by_type.pokemon                               AS type_pokemon,
  p.id IS NOT NULL                              AS known
FROM {{ source('files', 'trainers') }} t
LEFT JOIN {{ source('files', 'regions') }} r
  ON r.region = t.region AND r._haul_deleted IS NOT TRUE
LEFT JOIN {{ source('pokeapi', 'pokemon') }} p
  ON p.name = t.favourite AND p._haul_deleted IS NOT TRUE
LEFT JOIN (
  SELECT pokemon_id, "type" ->> '$.name' AS type_name
  FROM {{ source('pokeapi', 'pokemon_types') }}
  WHERE slot = 1 AND _haul_deleted IS NOT TRUE
) first ON first.pokemon_id = p.id
LEFT JOIN {{ ref('pokemon_by_type') }} by_type
  ON by_type.type_name = first.type_name
WHERE t._haul_deleted IS NOT TRUE
ORDER BY t.trainer
