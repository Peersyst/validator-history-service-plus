CREATE TABLE "node_probe_rollup_daily" (
	"node_public_key" text NOT NULL,
	"day_start" timestamp with time zone NOT NULL,
	"rtt_lt_10ms" integer NOT NULL,
	"rtt_lt_25ms" integer NOT NULL,
	"rtt_lt_50ms" integer NOT NULL,
	"rtt_lt_100ms" integer NOT NULL,
	"rtt_lt_250ms" integer NOT NULL,
	"rtt_lt_500ms" integer NOT NULL,
	"rtt_lt_1s" integer NOT NULL,
	"rtt_gte_1s" integer NOT NULL,
	"sum_rtt_ms" bigint NOT NULL,
	"success_count" integer NOT NULL,
	"timeout_count" integer NOT NULL,
	"connect_failed_count" integer NOT NULL,
	"handshake_failed_count" integer NOT NULL,
	"identity_mismatch_count" integer NOT NULL,
	CONSTRAINT "node_probe_rollup_daily_node_public_key_day_start_pk" PRIMARY KEY("node_public_key","day_start"),
	CONSTRAINT "node_probe_rollup_daily_counts_nonneg" CHECK ("node_probe_rollup_daily"."rtt_lt_10ms" >= 0 and "node_probe_rollup_daily"."rtt_lt_25ms" >= 0 and "node_probe_rollup_daily"."rtt_lt_50ms" >= 0 and "node_probe_rollup_daily"."rtt_lt_100ms" >= 0 and "node_probe_rollup_daily"."rtt_lt_250ms" >= 0 and "node_probe_rollup_daily"."rtt_lt_500ms" >= 0 and "node_probe_rollup_daily"."rtt_lt_1s" >= 0 and "node_probe_rollup_daily"."rtt_gte_1s" >= 0 and "node_probe_rollup_daily"."sum_rtt_ms" >= 0 and "node_probe_rollup_daily"."success_count" >= 0 and "node_probe_rollup_daily"."timeout_count" >= 0 and "node_probe_rollup_daily"."connect_failed_count" >= 0 and "node_probe_rollup_daily"."handshake_failed_count" >= 0 and "node_probe_rollup_daily"."identity_mismatch_count" >= 0)
);
--> statement-breakpoint
CREATE TABLE "node_probe_rollup_hourly" (
	"node_public_key" text NOT NULL,
	"hour_start" timestamp with time zone NOT NULL,
	"rtt_lt_10ms" integer NOT NULL,
	"rtt_lt_25ms" integer NOT NULL,
	"rtt_lt_50ms" integer NOT NULL,
	"rtt_lt_100ms" integer NOT NULL,
	"rtt_lt_250ms" integer NOT NULL,
	"rtt_lt_500ms" integer NOT NULL,
	"rtt_lt_1s" integer NOT NULL,
	"rtt_gte_1s" integer NOT NULL,
	"sum_rtt_ms" bigint NOT NULL,
	"success_count" integer NOT NULL,
	"timeout_count" integer NOT NULL,
	"connect_failed_count" integer NOT NULL,
	"handshake_failed_count" integer NOT NULL,
	"identity_mismatch_count" integer NOT NULL,
	CONSTRAINT "node_probe_rollup_hourly_node_public_key_hour_start_pk" PRIMARY KEY("node_public_key","hour_start"),
	CONSTRAINT "node_probe_rollup_hourly_counts_nonneg" CHECK ("node_probe_rollup_hourly"."rtt_lt_10ms" >= 0 and "node_probe_rollup_hourly"."rtt_lt_25ms" >= 0 and "node_probe_rollup_hourly"."rtt_lt_50ms" >= 0 and "node_probe_rollup_hourly"."rtt_lt_100ms" >= 0 and "node_probe_rollup_hourly"."rtt_lt_250ms" >= 0 and "node_probe_rollup_hourly"."rtt_lt_500ms" >= 0 and "node_probe_rollup_hourly"."rtt_lt_1s" >= 0 and "node_probe_rollup_hourly"."rtt_gte_1s" >= 0 and "node_probe_rollup_hourly"."sum_rtt_ms" >= 0 and "node_probe_rollup_hourly"."success_count" >= 0 and "node_probe_rollup_hourly"."timeout_count" >= 0 and "node_probe_rollup_hourly"."connect_failed_count" >= 0 and "node_probe_rollup_hourly"."handshake_failed_count" >= 0 and "node_probe_rollup_hourly"."identity_mismatch_count" >= 0)
);
--> statement-breakpoint
CREATE TABLE "node_endpoint" (
	"node_public_key" text PRIMARY KEY NOT NULL,
	"ip" text NOT NULL,
	"port" integer NOT NULL,
	"last_seen" timestamp with time zone NOT NULL,
	"last_geo_check_at" timestamp with time zone
);
--> statement-breakpoint
ALTER TABLE "node_geo" ADD COLUMN "ip" text NOT NULL;--> statement-breakpoint
ALTER TABLE "node_probe_rollup_daily" ADD CONSTRAINT "node_probe_rollup_daily_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "node_probe_rollup_hourly" ADD CONSTRAINT "node_probe_rollup_hourly_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "node_endpoint" ADD CONSTRAINT "node_endpoint_node_public_key_node_public_key_fk" FOREIGN KEY ("node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "node_probe_rollup_daily_day_brin" ON "node_probe_rollup_daily" USING brin ("day_start");--> statement-breakpoint
CREATE INDEX "node_probe_rollup_hourly_hour_brin" ON "node_probe_rollup_hourly" USING brin ("hour_start");