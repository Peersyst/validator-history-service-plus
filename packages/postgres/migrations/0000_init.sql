-- "validation" (by ledger_index) and "node_probe" (by observed_at) are declaratively range
-- partitioned. drizzle-kit cannot express PARTITION BY in a pgTable declaration, so the partitioned
-- shape is added here by hand. The TS schema in src/schema/validators.ts and src/schema/nodes.ts
-- stays unpartitioned: drizzle-kit generate diffs TS against its stored snapshot (never the live
-- database), so the unpartitioned declarations and these partitioned tables coexist without producing
-- spurious future diffs, and drizzle query building keeps working against the logical shape.
-- Consequence: drizzle-kit push and drizzle-kit pull must never run against this database; both
-- reconcile TS against the live catalog and would try to undo the partitioning. Only drizzle-kit
-- generate (snapshot diff) is safe. Range partitions are not declared here; they are created lazily by
-- the persistence layer (recordValidationObservations -> insertValidations, 512 ledgers per partition
-- aligned to multiples of 512; recordNodeProbes -> ensureProbePartitions, one UTC-hour partition per
-- distinct hour in a batch), so an insert never fails for want of one.
CREATE TABLE "validation" (
	"validator_master_key" text NOT NULL,
	"ledger_index" bigint NOT NULL,
	"ledger_hash" text NOT NULL,
	"status" text NOT NULL,
	"signing_time" timestamp with time zone,
	"arrival_time" timestamp with time zone NOT NULL,
	CONSTRAINT "validation_validator_master_key_ledger_index_ledger_hash_pk" PRIMARY KEY("validator_master_key","ledger_index","ledger_hash"),
	CONSTRAINT "validation_status_check" CHECK ("validation"."status" in ('full', 'partial'))
) PARTITION BY RANGE ("ledger_index");
--> statement-breakpoint
CREATE TABLE "validator" (
	"master_key" text PRIMARY KEY NOT NULL,
	"first_seen" timestamp with time zone NOT NULL
);
--> statement-breakpoint
CREATE TABLE "validator_status" (
	"master_key" text NOT NULL,
	"changed_at" timestamp with time zone NOT NULL,
	"version" text NOT NULL,
	"flag_ledger_index" bigint NOT NULL,
	CONSTRAINT "validator_status_master_key_changed_at_pk" PRIMARY KEY("master_key","changed_at")
);
--> statement-breakpoint
CREATE TABLE "validation_rollup_daily" (
	"validator_master_key" text NOT NULL,
	"day_start" timestamp with time zone NOT NULL,
	"signed_full" integer NOT NULL,
	"signed_partial" integer NOT NULL,
	"divergent" integer NOT NULL,
	"ledgers_observed" integer NOT NULL,
	"arr_lt_500ms" integer NOT NULL,
	"arr_lt_1s" integer NOT NULL,
	"arr_lt_2s" integer NOT NULL,
	"arr_lt_4s" integer NOT NULL,
	"arr_lt_8s" integer NOT NULL,
	"arr_lt_30s" integer NOT NULL,
	"arr_gte_30s" integer NOT NULL,
	"arr_unknown" integer NOT NULL,
	CONSTRAINT "validation_rollup_daily_validator_master_key_day_start_pk" PRIMARY KEY("validator_master_key","day_start")
);
--> statement-breakpoint
CREATE TABLE "validation_rollup_hourly" (
	"validator_master_key" text NOT NULL,
	"hour_start" timestamp with time zone NOT NULL,
	"signed_full" integer NOT NULL,
	"signed_partial" integer NOT NULL,
	"divergent" integer NOT NULL,
	"ledgers_observed" integer NOT NULL,
	"arr_lt_500ms" integer NOT NULL,
	"arr_lt_1s" integer NOT NULL,
	"arr_lt_2s" integer NOT NULL,
	"arr_lt_4s" integer NOT NULL,
	"arr_lt_8s" integer NOT NULL,
	"arr_lt_30s" integer NOT NULL,
	"arr_gte_30s" integer NOT NULL,
	"arr_unknown" integer NOT NULL,
	CONSTRAINT "validation_rollup_hourly_validator_master_key_hour_start_pk" PRIMARY KEY("validator_master_key","hour_start")
);
--> statement-breakpoint
CREATE TABLE "ledger" (
	"ledger_index" bigint PRIMARY KEY NOT NULL,
	"close_time" timestamp with time zone NOT NULL,
	"ledger_hash" text NOT NULL,
	"txn_count" integer NOT NULL,
	"fork_detected" boolean DEFAULT false NOT NULL
);
--> statement-breakpoint
CREATE TABLE "amendment" (
	"amendment_id" text PRIMARY KEY NOT NULL,
	"name" text,
	CONSTRAINT "amendment_id_upper_hex" CHECK ("amendment"."amendment_id" ~ '^[0-9A-F]{64}$')
);
--> statement-breakpoint
CREATE TABLE "amendment_status" (
	"amendment_id" text NOT NULL,
	"changed_at" timestamp with time zone NOT NULL,
	"enabled" boolean,
	"supported" boolean,
	CONSTRAINT "amendment_status_amendment_id_changed_at_pk" PRIMARY KEY("amendment_id","changed_at")
);
--> statement-breakpoint
CREATE TABLE "amendment_vote" (
	"validator_master_key" text NOT NULL,
	"amendment_id" text NOT NULL,
	"changed_at" timestamp with time zone NOT NULL,
	"vote" boolean NOT NULL,
	"flag_ledger_index" bigint NOT NULL,
	CONSTRAINT "amendment_vote_validator_master_key_amendment_id_changed_at_pk" PRIMARY KEY("validator_master_key","amendment_id","changed_at")
);
--> statement-breakpoint
CREATE TABLE "manifest" (
	"master_key" text NOT NULL,
	"seq" bigint NOT NULL,
	"observed_at" timestamp with time zone NOT NULL,
	"signing_key" text,
	"domain" text,
	"revoked" boolean DEFAULT false NOT NULL,
	"manifest_hex" text,
	CONSTRAINT "manifest_master_key_seq_pk" PRIMARY KEY("master_key","seq"),
	CONSTRAINT "manifest_revoked_shape" CHECK ("manifest"."revoked" = false or "manifest"."signing_key" is null)
);
--> statement-breakpoint
CREATE TABLE "node" (
	"public_key" text PRIMARY KEY NOT NULL,
	"first_seen" timestamp with time zone NOT NULL
);
--> statement-breakpoint
CREATE TABLE "node_connection_session" (
	"session_id" bigserial PRIMARY KEY NOT NULL,
	"node_public_key" text NOT NULL,
	"endpoint_url" text NOT NULL,
	"opened_at" timestamp with time zone NOT NULL,
	"closed_at" timestamp with time zone,
	"close_reason" text,
	"close_code" integer,
	CONSTRAINT "node_connection_session_interval_order" CHECK ("node_connection_session"."closed_at" is null or "node_connection_session"."closed_at" >= "node_connection_session"."opened_at"),
	CONSTRAINT "node_connection_session_close_lifecycle" CHECK (("node_connection_session"."closed_at" is null and "node_connection_session"."close_reason" is null and "node_connection_session"."close_code" is null) or ("node_connection_session"."closed_at" is not null and "node_connection_session"."close_reason" is not null))
);
--> statement-breakpoint
CREATE TABLE "node_coverage" (
	"node_public_key" text NOT NULL,
	"epoch_start" timestamp with time zone NOT NULL,
	"oldest_ledger" bigint,
	"ledger_ranges" integer,
	"newest_ledger" bigint,
	"ledger_count" bigint,
	"last_seen_at" timestamp with time zone NOT NULL,
	"superseded_at" timestamp with time zone,
	CONSTRAINT "node_coverage_node_public_key_epoch_start_pk" PRIMARY KEY("node_public_key","epoch_start")
);
--> statement-breakpoint
CREATE TABLE "node_geo" (
	"node_public_key" text NOT NULL,
	"changed_at" timestamp with time zone NOT NULL,
	"lat" double precision NOT NULL,
	"lon" double precision NOT NULL,
	"country" text,
	"country_code" text,
	"region" text,
	"region_code" text,
	CONSTRAINT "node_geo_node_public_key_changed_at_pk" PRIMARY KEY("node_public_key","changed_at")
);
--> statement-breakpoint
CREATE TABLE "node_probe" (
	"node_public_key" text NOT NULL,
	"observed_at" timestamp with time zone NOT NULL,
	"rtt_ms" integer,
	"result" text NOT NULL,
	CONSTRAINT "node_probe_node_public_key_observed_at_pk" PRIMARY KEY("node_public_key","observed_at")
) PARTITION BY RANGE ("observed_at");
--> statement-breakpoint
CREATE TABLE "node_state" (
	"node_public_key" text NOT NULL,
	"changed_at" timestamp with time zone NOT NULL,
	"server_state" text NOT NULL,
	CONSTRAINT "node_state_node_public_key_changed_at_pk" PRIMARY KEY("node_public_key","changed_at")
);
--> statement-breakpoint
CREATE TABLE "node_version" (
	"node_public_key" text NOT NULL,
	"changed_at" timestamp with time zone NOT NULL,
	"version" text NOT NULL,
	"direct" boolean DEFAULT true NOT NULL,
	CONSTRAINT "node_version_node_public_key_changed_at_pk" PRIMARY KEY("node_public_key","changed_at")
);
--> statement-breakpoint
CREATE TABLE "negative_unl" (
	"validator_master_key" text NOT NULL,
	"disabled_from_index" bigint NOT NULL,
	"disabled_from_time" timestamp with time zone,
	"disabled_to_index" bigint,
	"disabled_to_time" timestamp with time zone,
	CONSTRAINT "negative_unl_validator_master_key_disabled_from_index_pk" PRIMARY KEY("validator_master_key","disabled_from_index"),
	CONSTRAINT "negative_unl_interval_order" CHECK ("negative_unl"."disabled_to_index" is null or "negative_unl"."disabled_to_index" >= "negative_unl"."disabled_from_index")
);
--> statement-breakpoint
CREATE TABLE "publisher" (
	"publisher_id" text PRIMARY KEY NOT NULL,
	"uri" text,
	"name" text,
	CONSTRAINT "publisher_id_upper_hex" CHECK ("publisher"."publisher_id" ~ '^[0-9A-F]{66}$')
);
--> statement-breakpoint
CREATE TABLE "publisher_manifest" (
	"publisher_id" text NOT NULL,
	"seq" bigint NOT NULL,
	"observed_at" timestamp with time zone NOT NULL,
	"signing_key" text,
	"domain" text,
	"revoked" boolean DEFAULT false NOT NULL,
	"manifest_hex" text NOT NULL,
	CONSTRAINT "publisher_manifest_publisher_id_seq_pk" PRIMARY KEY("publisher_id","seq"),
	CONSTRAINT "publisher_manifest_revoked_shape" CHECK ("publisher_manifest"."revoked" = false or "publisher_manifest"."signing_key" is null)
);
--> statement-breakpoint
CREATE TABLE "unl_list" (
	"publisher_id" text NOT NULL,
	"list_sequence" bigint NOT NULL,
	"version" integer NOT NULL,
	"source_uri" text NOT NULL,
	"effective_time" timestamp with time zone,
	"expiration_time" timestamp with time zone NOT NULL,
	"accepted_at" timestamp with time zone NOT NULL,
	"blob" text NOT NULL,
	"blob_sha256" text NOT NULL,
	"signature" text NOT NULL,
	"publisher_manifest_seq" bigint NOT NULL,
	CONSTRAINT "unl_list_publisher_id_list_sequence_pk" PRIMARY KEY("publisher_id","list_sequence"),
	CONSTRAINT "unl_list_version_check" CHECK ("unl_list"."version" in (1, 2)),
	CONSTRAINT "unl_list_expiration_after_effective" CHECK ("unl_list"."effective_time" is null or "unl_list"."expiration_time" > "unl_list"."effective_time")
);
--> statement-breakpoint
CREATE TABLE "unl_list_entry" (
	"publisher_id" text NOT NULL,
	"list_sequence" bigint NOT NULL,
	"validator_master_key" text NOT NULL,
	"validator_manifest_seq" bigint,
	CONSTRAINT "unl_list_entry_publisher_id_list_sequence_validator_master_key_pk" PRIMARY KEY("publisher_id","list_sequence","validator_master_key")
);
--> statement-breakpoint
CREATE TABLE "collector_event" (
	"id" bigserial PRIMARY KEY NOT NULL,
	"observed_at" timestamp with time zone NOT NULL,
	"kind" text NOT NULL,
	"subject" text,
	"ledger_index" bigint,
	"reason" text,
	"count" integer
);
--> statement-breakpoint
CREATE TABLE "crawl_run" (
	"crawl_id" bigserial PRIMARY KEY NOT NULL,
	"started_at" timestamp with time zone NOT NULL,
	"finished_at" timestamp with time zone,
	"nodes_discovered" integer,
	"result" text,
	CONSTRAINT "crawl_run_result_check" CHECK ("crawl_run"."result" is null or "crawl_run"."result" in ('success', 'timeout', 'error', 'interrupted')),
	CONSTRAINT "crawl_run_lifecycle_check" CHECK (("crawl_run"."finished_at" is null and "crawl_run"."result" is null) or ("crawl_run"."finished_at" is not null and "crawl_run"."result" is not null))
);
--> statement-breakpoint
CREATE TABLE "observer_status" (
	"observed_at" timestamp with time zone PRIMARY KEY NOT NULL,
	"connected_nodes" integer,
	"ledger_stream_last_msg" timestamp with time zone,
	"validations_stream_last_msg" timestamp with time zone,
	"manifests_stream_last_msg" timestamp with time zone,
	"version" text
);
--> statement-breakpoint
ALTER TABLE "validation" ADD CONSTRAINT "validation_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "validator_status" ADD CONSTRAINT "validator_status_master_key_validator_master_key_fk" FOREIGN KEY ("master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "validation_rollup_daily" ADD CONSTRAINT "validation_rollup_daily_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "validation_rollup_hourly" ADD CONSTRAINT "validation_rollup_hourly_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "amendment_status" ADD CONSTRAINT "amendment_status_amendment_id_amendment_amendment_id_fk" FOREIGN KEY ("amendment_id") REFERENCES "public"."amendment"("amendment_id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "amendment_vote" ADD CONSTRAINT "amendment_vote_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "amendment_vote" ADD CONSTRAINT "amendment_vote_amendment_id_amendment_amendment_id_fk" FOREIGN KEY ("amendment_id") REFERENCES "public"."amendment"("amendment_id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "manifest" ADD CONSTRAINT "manifest_master_key_validator_master_key_fk" FOREIGN KEY ("master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "node_connection_session" ADD CONSTRAINT "node_connection_session_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "node_coverage" ADD CONSTRAINT "node_coverage_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "node_geo" ADD CONSTRAINT "node_geo_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "node_probe" ADD CONSTRAINT "node_probe_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "node_state" ADD CONSTRAINT "node_state_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "node_version" ADD CONSTRAINT "node_version_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "negative_unl" ADD CONSTRAINT "negative_unl_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "publisher_manifest" ADD CONSTRAINT "publisher_manifest_publisher_id_publisher_publisher_id_fk" FOREIGN KEY ("publisher_id") REFERENCES "public"."publisher"("publisher_id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "unl_list" ADD CONSTRAINT "unl_list_publisher_id_publisher_publisher_id_fk" FOREIGN KEY ("publisher_id") REFERENCES "public"."publisher"("publisher_id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "unl_list" ADD CONSTRAINT "unl_list_publisher_id_publisher_manifest_seq_publisher_manifest_publisher_id_seq_fk" FOREIGN KEY ("publisher_id","publisher_manifest_seq") REFERENCES "public"."publisher_manifest"("publisher_id","seq") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "unl_list_entry" ADD CONSTRAINT "unl_list_entry_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "unl_list_entry" ADD CONSTRAINT "unl_list_entry_publisher_id_list_sequence_unl_list_publisher_id_list_sequence_fk" FOREIGN KEY ("publisher_id","list_sequence") REFERENCES "public"."unl_list"("publisher_id","list_sequence") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "unl_list_entry" ADD CONSTRAINT "unl_list_entry_validator_master_key_validator_manifest_seq_manifest_master_key_seq_fk" FOREIGN KEY ("validator_master_key","validator_manifest_seq") REFERENCES "public"."manifest"("master_key","seq") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "validation_ledger_brin" ON "validation" USING brin ("ledger_index");--> statement-breakpoint
CREATE UNIQUE INDEX "validator_status_one_per_flag" ON "validator_status" USING btree ("master_key","flag_ledger_index");--> statement-breakpoint
CREATE INDEX "validator_status_flag_idx" ON "validator_status" USING btree ("flag_ledger_index");--> statement-breakpoint
CREATE INDEX "validation_rollup_daily_day_brin" ON "validation_rollup_daily" USING brin ("day_start");--> statement-breakpoint
CREATE INDEX "validation_rollup_hourly_hour_brin" ON "validation_rollup_hourly" USING brin ("hour_start");--> statement-breakpoint
CREATE INDEX "ledger_close_brin" ON "ledger" USING brin ("close_time");--> statement-breakpoint
CREATE UNIQUE INDEX "amendment_vote_one_per_flag" ON "amendment_vote" USING btree ("validator_master_key","amendment_id","flag_ledger_index");--> statement-breakpoint
CREATE INDEX "amendment_vote_flag_idx" ON "amendment_vote" USING btree ("flag_ledger_index","amendment_id");--> statement-breakpoint
CREATE INDEX "manifest_signing_key_idx" ON "manifest" USING btree ("signing_key") WHERE "manifest"."signing_key" is not null;--> statement-breakpoint
CREATE INDEX "node_connection_session_opened_brin" ON "node_connection_session" USING brin ("opened_at");--> statement-breakpoint
CREATE INDEX "node_connection_session_closed" ON "node_connection_session" USING btree ("closed_at");--> statement-breakpoint
CREATE UNIQUE INDEX "node_connection_session_one_open" ON "node_connection_session" USING btree ("node_public_key") WHERE "node_connection_session"."closed_at" is null;--> statement-breakpoint
CREATE UNIQUE INDEX "node_coverage_one_current" ON "node_coverage" USING btree ("node_public_key") WHERE "node_coverage"."superseded_at" is null;--> statement-breakpoint
CREATE INDEX "node_probe_observed_brin" ON "node_probe" USING brin ("observed_at");--> statement-breakpoint
CREATE UNIQUE INDEX "negative_unl_one_open" ON "negative_unl" USING btree ("validator_master_key") WHERE "negative_unl"."disabled_to_index" is null;--> statement-breakpoint
CREATE UNIQUE INDEX "unl_list_blob_unique" ON "unl_list" USING btree ("publisher_id","blob_sha256");--> statement-breakpoint
CREATE INDEX "unl_list_window_idx" ON "unl_list" USING btree ("publisher_id","effective_time","expiration_time");--> statement-breakpoint
CREATE INDEX "unl_list_entry_validator_idx" ON "unl_list_entry" USING btree ("validator_master_key");--> statement-breakpoint
CREATE INDEX "collector_event_observed_brin" ON "collector_event" USING brin ("observed_at");--> statement-breakpoint
CREATE UNIQUE INDEX "crawl_run_one_open" ON "crawl_run" USING btree ((1)) WHERE "crawl_run"."finished_at" is null;