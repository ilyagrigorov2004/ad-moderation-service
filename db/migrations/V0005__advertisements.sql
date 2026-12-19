-- Keep existing rows, foreign keys and the identity sequence.
ALTER TABLE ads RENAME TO advertisements;
ALTER INDEX ads_seller_id_idx RENAME TO advertisements_seller_id_idx;

-- Updatable view for clients of the previous schema.
CREATE VIEW ads AS
SELECT id, seller_id, name, description, category, images_qty, is_closed
FROM advertisements;
