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
ALTER TABLE "validation_rollup_daily" ADD CONSTRAINT "validation_rollup_daily_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "validation_rollup_hourly" ADD CONSTRAINT "validation_rollup_hourly_validator_master_key_validator_master_key_fk" FOREIGN KEY ("validator_master_key") REFERENCES "public"."validator"("master_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "validation_rollup_daily_day_brin" ON "validation_rollup_daily" USING brin ("day_start");--> statement-breakpoint
CREATE INDEX "validation_rollup_hourly_hour_brin" ON "validation_rollup_hourly" USING brin ("hour_start");