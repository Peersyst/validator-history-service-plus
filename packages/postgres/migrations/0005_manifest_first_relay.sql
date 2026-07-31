CREATE TABLE "manifest_first_relay" (
	"master_key" text NOT NULL,
	"seq" bigint NOT NULL,
	"reporting_node_public_key" text NOT NULL,
	"first_observed_at" timestamp with time zone NOT NULL,
	CONSTRAINT "manifest_first_relay_master_key_seq_pk" PRIMARY KEY("master_key","seq")
);
--> statement-breakpoint
ALTER TABLE "manifest_first_relay" ADD CONSTRAINT "manifest_first_relay_reporting_node_public_key_node_public_key_fk" FOREIGN KEY ("reporting_node_public_key") REFERENCES "public"."node"("public_key") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "manifest_first_relay" ADD CONSTRAINT "manifest_first_relay_master_key_seq_manifest_master_key_seq_fk" FOREIGN KEY ("master_key","seq") REFERENCES "public"."manifest"("master_key","seq") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "manifest_first_relay_observed_brin" ON "manifest_first_relay" USING brin ("first_observed_at");
