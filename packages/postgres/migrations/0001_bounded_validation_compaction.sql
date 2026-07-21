CREATE TABLE "validation_partition_rollup_hourly" (
	"partition_start" bigint NOT NULL,
	"validator_master_key" text NOT NULL,
	"hour_start" timestamp with time zone NOT NULL,
	"opportunity_count" integer NOT NULL,
	"signed_in_window" integer NOT NULL,
	"full_in_window_observed" integer NOT NULL,
	"late_full_only" integer NOT NULL,
	"partial_only" integer NOT NULL,
	"confirmed_full_observed" integer NOT NULL,
	"unconfirmed_full_observed" integer NOT NULL,
	"validation_observed" integer NOT NULL,
	"arr_lt_500ms" integer NOT NULL,
	"arr_lt_1s" integer NOT NULL,
	"arr_lt_2s" integer NOT NULL,
	"arr_lt_4s" integer NOT NULL,
	"arr_lt_8s" integer NOT NULL,
	"arr_lt_30s" integer NOT NULL,
	"arr_gte_30s" integer NOT NULL,
	CONSTRAINT "validation_partition_rollup_hourly_partition_start_validator_master_key_hour_start_pk" PRIMARY KEY("partition_start","validator_master_key","hour_start"),
	CONSTRAINT "validation_partition_rollup_hourly_partition_start_safe_nonneg" CHECK ("validation_partition_rollup_hourly"."partition_start" >= 0 and "validation_partition_rollup_hourly"."partition_start" <= 9007199254740991),
	CONSTRAINT "validation_partition_rollup_hourly_counts_nonneg" CHECK (
                "validation_partition_rollup_hourly"."opportunity_count" >= 0
                and "validation_partition_rollup_hourly"."signed_in_window" >= 0
                and "validation_partition_rollup_hourly"."full_in_window_observed" >= 0
                and "validation_partition_rollup_hourly"."late_full_only" >= 0
                and "validation_partition_rollup_hourly"."partial_only" >= 0
                and "validation_partition_rollup_hourly"."confirmed_full_observed" >= 0
                and "validation_partition_rollup_hourly"."unconfirmed_full_observed" >= 0
                and "validation_partition_rollup_hourly"."validation_observed" >= 0
                and "validation_partition_rollup_hourly"."arr_lt_500ms" >= 0
                and "validation_partition_rollup_hourly"."arr_lt_1s" >= 0
                and "validation_partition_rollup_hourly"."arr_lt_2s" >= 0
                and "validation_partition_rollup_hourly"."arr_lt_4s" >= 0
                and "validation_partition_rollup_hourly"."arr_lt_8s" >= 0
                and "validation_partition_rollup_hourly"."arr_lt_30s" >= 0
                and "validation_partition_rollup_hourly"."arr_gte_30s" >= 0
            ),
	CONSTRAINT "validation_partition_rollup_hourly_classification_consistent" CHECK (
                "validation_partition_rollup_hourly"."signed_in_window" <= "validation_partition_rollup_hourly"."opportunity_count"
                and "validation_partition_rollup_hourly"."signed_in_window" <= "validation_partition_rollup_hourly"."full_in_window_observed"
                and "validation_partition_rollup_hourly"."confirmed_full_observed" = "validation_partition_rollup_hourly"."full_in_window_observed" + "validation_partition_rollup_hourly"."late_full_only"
                and "validation_partition_rollup_hourly"."confirmed_full_observed" + "validation_partition_rollup_hourly"."partial_only" <= "validation_partition_rollup_hourly"."validation_observed"
                and "validation_partition_rollup_hourly"."unconfirmed_full_observed" + "validation_partition_rollup_hourly"."partial_only" <= "validation_partition_rollup_hourly"."validation_observed"
                and "validation_partition_rollup_hourly"."validation_observed"
                    <= "validation_partition_rollup_hourly"."confirmed_full_observed" + "validation_partition_rollup_hourly"."unconfirmed_full_observed" + "validation_partition_rollup_hourly"."partial_only"
                and "validation_partition_rollup_hourly"."arr_lt_500ms"
                    + "validation_partition_rollup_hourly"."arr_lt_1s"
                    + "validation_partition_rollup_hourly"."arr_lt_2s"
                    + "validation_partition_rollup_hourly"."arr_lt_4s"
                    + "validation_partition_rollup_hourly"."arr_lt_8s"
                    + "validation_partition_rollup_hourly"."arr_lt_30s"
                    + "validation_partition_rollup_hourly"."arr_gte_30s"
                    = "validation_partition_rollup_hourly"."confirmed_full_observed"
            )
);
--> statement-breakpoint
ALTER TABLE "validation_retention_state" ADD COLUMN "classified_floor_ledger_index" bigint DEFAULT 0 NOT NULL;--> statement-breakpoint
ALTER TABLE "validation_retention_state" ADD COLUMN "next_rollup_hour_start" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "validation_retention_state" ADD COLUMN "initial_rollup_hour_start" timestamp with time zone;--> statement-breakpoint
ALTER TABLE "validation_partition_rollup_hourly" ADD CONSTRAINT "validation_partition_rollup_hourly_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "validation_retention_state" ADD CONSTRAINT "validation_retention_state_classified_floor_nonneg" CHECK ("validation_retention_state"."classified_floor_ledger_index" >= 0);--> statement-breakpoint
ALTER TABLE "validation_retention_state" ADD CONSTRAINT "validation_retention_state_classified_floor_safe" CHECK ("validation_retention_state"."classified_floor_ledger_index" <= 9007199254740991);--> statement-breakpoint
ALTER TABLE "validation_retention_state" ADD CONSTRAINT "validation_retention_state_next_rollup_hour_utc" CHECK (
                "validation_retention_state"."next_rollup_hour_start" is null
                or "validation_retention_state"."next_rollup_hour_start" at time zone 'UTC'
                    = date_trunc('hour', "validation_retention_state"."next_rollup_hour_start" at time zone 'UTC')
            );--> statement-breakpoint
ALTER TABLE "validation_retention_state" ADD CONSTRAINT "validation_retention_state_initial_rollup_hour_utc" CHECK (
                "validation_retention_state"."initial_rollup_hour_start" is null
                or "validation_retention_state"."initial_rollup_hour_start" at time zone 'UTC'
                    = date_trunc('hour', "validation_retention_state"."initial_rollup_hour_start" at time zone 'UTC')
            );--> statement-breakpoint
-- Preserve existing physical-retention progress before enforcing the two-floor invariant.
UPDATE "validation_retention_state"
SET "classified_floor_ledger_index" = "raw_floor_ledger_index";--> statement-breakpoint
ALTER TABLE "validation_retention_state" ADD CONSTRAINT "validation_retention_state_floor_order" CHECK ("validation_retention_state"."raw_floor_ledger_index" <= "validation_retention_state"."classified_floor_ledger_index");
