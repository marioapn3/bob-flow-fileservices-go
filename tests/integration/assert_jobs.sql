DO $$
BEGIN
    IF (SELECT count(*) FROM upload_sessions WHERE owner_id LIKE 'integration-%' AND state = 'COMPLETED') < 2 THEN
        RAISE EXCEPTION 'Expected completed single and multipart integration files';
    END IF;

    IF EXISTS (
        SELECT FROM files f JOIN upload_sessions s ON s.file_id=f.id
        WHERE f.owner_id LIKE 'integration-%'
          AND (
            (SELECT count(*) FROM media_jobs WHERE file_id = f.id) <> CASE WHEN s.state = 'COMPLETED' THEN 1 ELSE 0 END
            OR
            EXISTS (SELECT 1 FROM outbox_events WHERE aggregate_id = f.id AND event_type LIKE 'media.%.process.v1')
                IS DISTINCT FROM (s.state = 'COMPLETED')
          )
    ) THEN
        RAISE EXCEPTION 'Each completed integration file must have one job and a processing command';
    END IF;

    IF EXISTS (
        SELECT FROM files f
        JOIN media_jobs j ON j.file_id = f.id
        JOIN outbox_events e ON e.aggregate_id = f.id
        WHERE f.owner_id LIKE 'integration-%'
          AND e.event_type LIKE 'media.%.process.v1'
          AND (f.source_version IS NULL OR f.source_version = 'null'
               OR j.source_version <> f.source_version
               OR e.payload->>'sourceVersion' IS DISTINCT FROM f.source_version
               OR e.payload->>'jobId' IS DISTINCT FROM j.id::text
               OR e.payload->>'eventId' IS DISTINCT FROM e.id::text)
    ) THEN
        RAISE EXCEPTION 'Completion must pin the same S3 version in the file, job and outbox event';
    END IF;
END $$;
