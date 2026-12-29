CREATE TYPE "public"."import_batch_retry_reason" AS ENUM('error', 'rate_limited');--> statement-breakpoint
ALTER TABLE "external_mappings" ADD COLUMN "external_url" text;--> statement-breakpoint
ALTER TABLE "import_batches" ADD COLUMN "retry_reason" "import_batch_retry_reason";--> statement-breakpoint
ALTER TABLE "processed_events" ADD COLUMN "duplicate_count" integer DEFAULT 0 NOT NULL;