CREATE TABLE "stream_network_mismatch" (
	"id" bigserial PRIMARY KEY NOT NULL,
	"node_public_key" text NOT NULL,
	"endpoint_url" text NOT NULL,
	"expected_network_id" bigint NOT NULL,
	"actual_network_id" bigint NOT NULL,
	"first_observed_at" timestamp with time zone NOT NULL,
	"last_observed_at" timestamp with time zone NOT NULL,
	"recent_until" timestamp with time zone NOT NULL,
	CONSTRAINT "stream_network_mismatch_network_ids_safe_nonneg" CHECK ("stream_network_mismatch"."expected_network_id" >= 0 and "stream_network_mismatch"."expected_network_id" <= 9007199254740991 and "stream_network_mismatch"."actual_network_id" >= 0 and "stream_network_mismatch"."actual_network_id" <= 9007199254740991),
	CONSTRAINT "stream_network_mismatch_different_networks" CHECK ("stream_network_mismatch"."expected_network_id" <> "stream_network_mismatch"."actual_network_id"),
	CONSTRAINT "stream_network_mismatch_observation_order" CHECK ("stream_network_mismatch"."first_observed_at" <= "stream_network_mismatch"."last_observed_at" and "stream_network_mismatch"."last_observed_at" <= "stream_network_mismatch"."recent_until")
);
--> statement-breakpoint
ALTER TABLE "node_connection_session" DROP CONSTRAINT "node_connection_session_close_reason_check";--> statement-breakpoint
ALTER TABLE "stream_network_mismatch" ADD CONSTRAINT "stream_network_mismatch_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "stream_network_mismatch_episode_identity" ON "stream_network_mismatch" USING btree ("node_public_key","endpoint_url","expected_network_id","actual_network_id","first_observed_at");--> statement-breakpoint
CREATE INDEX "stream_network_mismatch_identity_latest" ON "stream_network_mismatch" USING btree ("node_public_key","endpoint_url","expected_network_id","actual_network_id","last_observed_at");--> statement-breakpoint
CREATE INDEX "stream_network_mismatch_recent_until_brin" ON "stream_network_mismatch" USING brin ("recent_until");--> statement-breakpoint
ALTER TABLE "node_connection_session" ADD CONSTRAINT "node_connection_session_close_reason_check" CHECK ("node_connection_session"."close_reason" is null or "node_connection_session"."close_reason" in ('close', 'error', 'observer_shutdown', 'observer_restart', 'superseded', 'stale', 'network_mismatch'));--> statement-breakpoint
CREATE VIEW "public"."stream_network_mismatch_status" AS (select "id", "node_public_key", "endpoint_url", "expected_network_id", "actual_network_id", "first_observed_at", "last_observed_at", "recent_until", case when "recent_until" >= now() then 'recent' else 'stale' end as "status" from "stream_network_mismatch");