-- Provider-independent request accounting, distinct from task-claim admission.
CREATE TABLE request_budgets (
 key text PRIMARY KEY,
 period_end timestamptz NOT NULL,
 request_budget bigint NOT NULL CHECK (request_budget > 0),
 row_budget bigint NOT NULL CHECK (row_budget >= 0),
 requests_used bigint NOT NULL DEFAULT 0,
 rows_reserved bigint NOT NULL DEFAULT 0,
 spacing_seconds double precision NOT NULL CHECK (spacing_seconds >= 1),
 next_at timestamptz NOT NULL DEFAULT now(),
 token text,
 active_until timestamptz NOT NULL DEFAULT now()
);
