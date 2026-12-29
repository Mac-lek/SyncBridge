ALTER TYPE "public"."import_batch_status" ADD VALUE 'failed';--> statement-breakpoint
ALTER TYPE "public"."import_job_status" ADD VALUE 'failed';--> statement-breakpoint
ALTER TABLE "import_batches" ADD COLUMN "attempts" integer DEFAULT 0 NOT NULL;--> statement-breakpoint
ALTER TABLE "import_batches" ADD COLUMN "not_before" timestamp with time zone;