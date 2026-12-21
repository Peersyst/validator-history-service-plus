DROP INDEX "node_peer_listing_one_current";--> statement-breakpoint
DROP INDEX "node_peer_listing_current_listed";--> statement-breakpoint
ALTER TABLE "node_peer_listing" DROP CONSTRAINT "node_peer_listing_source_node_public_key_listed_node_public_key_epoch_start_pk";--> statement-breakpoint
ALTER TABLE "node_peer_listing" ADD COLUMN "id" bigserial PRIMARY KEY NOT NULL;--> statement-breakpoint
CREATE UNIQUE INDEX "node_peer_listing_epoch" ON "node_peer_listing" USING btree ("source_node_public_key",sha256("listed_node_public_key"::bytea),"epoch_start");--> statement-breakpoint
CREATE UNIQUE INDEX "node_peer_listing_one_current" ON "node_peer_listing" USING btree ("source_node_public_key",sha256("listed_node_public_key"::bytea)) WHERE "node_peer_listing"."superseded_at" is null;--> statement-breakpoint
CREATE INDEX "node_peer_listing_current_listed" ON "node_peer_listing" USING btree ("listed_node_public_key") WHERE "node_peer_listing"."superseded_at" is null;--> statement-breakpoint
ALTER TABLE "publisher" DROP CONSTRAINT "publisher_id_upper_hex";--> statement-breakpoint
DROP INDEX "unl_list_blob_unique";--> statement-breakpoint
ALTER TABLE "unl_list_entry" DROP CONSTRAINT "unl_list_entry_publisher_id_list_sequence_validator_master_key_pk";--> statement-breakpoint
ALTER TABLE "unl_list_entry" ADD COLUMN "id" bigserial PRIMARY KEY NOT NULL;--> statement-breakpoint
CREATE UNIQUE INDEX "unl_list_entry_identity" ON "unl_list_entry" USING btree ("publisher_id","list_sequence",sha256("validator_master_key"::bytea));--> statement-breakpoint
CREATE UNIQUE INDEX "unl_list_blob_unique" ON "unl_list" USING btree (sha256("publisher_id"::bytea),"blob_sha256");--> statement-breakpoint
ALTER TABLE "publisher" ADD CONSTRAINT "publisher_id_upper_hex" CHECK (length("publisher"."publisher_id") in (66, 2624) and "publisher"."publisher_id" ~ '^[0-9A-F]+$');