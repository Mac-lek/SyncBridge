CREATE TABLE IF NOT EXISTS "issue_embeddings" (
	"issue_id" uuid NOT NULL,
	"chunk_index" integer NOT NULL,
	"content" text NOT NULL,
	"embedding" vector(1024) NOT NULL,
	"source_hash" text NOT NULL,
	"model" text NOT NULL,
	"embedded_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "issue_embeddings_issue_id_chunk_index_pk" PRIMARY KEY("issue_id","chunk_index")
);
--> statement-breakpoint
DO $$ BEGIN
 ALTER TABLE "issue_embeddings" ADD CONSTRAINT "issue_embeddings_issue_id_issues_id_fk" FOREIGN KEY ("issue_id") REFERENCES "public"."issues"("id") ON DELETE cascade ON UPDATE no action;
EXCEPTION
 WHEN duplicate_object THEN null;
END $$;
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "issue_embeddings_hnsw" ON "issue_embeddings" USING hnsw ("embedding" vector_cosine_ops);