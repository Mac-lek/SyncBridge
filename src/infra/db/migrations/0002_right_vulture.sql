CREATE TYPE "public"."import_batch_status" AS ENUM('pending', 'in_progress', 'completed');--> statement-breakpoint
CREATE SEQUENCE "public"."import_fencing_token_seq" INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 CACHE 1;--> statement-breakpoint
CREATE TABLE IF NOT EXISTS "import_batches" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"job_id" uuid NOT NULL,
	"seq" integer NOT NULL,
	"cursor_in" text,
	"status" "import_batch_status" DEFAULT 'pending' NOT NULL,
	"locked_by" text,
	"lease_expires_at" timestamp with time zone,
	"fencing_token" bigint,
	"item_count" integer,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "uq_batch_job_seq" UNIQUE("job_id","seq")
);
