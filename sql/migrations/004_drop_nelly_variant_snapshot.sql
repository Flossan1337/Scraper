-- Drop nelly_variant_snapshot (applied 2026-12-05).
-- One row per Nelly/NlyMan product-colour per day (~32.8k rows/day, ~7 MB/day)
-- had grown to 883 MB / 4.2M rows - 79% of the database - and pushed the
-- Supabase project over the free plan's 500 MB. Nothing read it (no view, no
-- Power Query), and track_nelly_inventory.py was removed from daily.yml at the
-- same time since the Nelly pipelines are no longer used.
DROP TABLE IF EXISTS nelly_variant_snapshot;
