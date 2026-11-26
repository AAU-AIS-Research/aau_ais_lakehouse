--#region Facts  (drop first: depends on the grid cell dimension)
DROP TABLE IF EXISTS lakehouse.fact.ais_traj_grid_fact;
--#endregion

--#region Dimensions
DROP TABLE IF EXISTS dim.grid_cell_dim;
DROP TABLE IF EXISTS dim.grid_type_dim;
--#endregion

--#region Sequences
DROP SEQUENCE IF EXISTS dim.grid_cell_dim_grid_cell_sk_seq;
DROP SEQUENCE IF EXISTS dim.grid_type_dim_grid_type_id_seq;
--#endregion
