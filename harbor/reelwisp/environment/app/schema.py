"""PostgreSQL schema for the ReelWisp new stack."""

DDL = [
    """CREATE TABLE IF NOT EXISTS users (
        user_id text PRIMARY KEY,
        handle text NOT NULL,
        display_name text,
        bio text,
        is_deleted boolean NOT NULL DEFAULT false,
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(),
        deleted_at timestamptz
    )""",
    """CREATE TABLE IF NOT EXISTS follows (
        follower_id text NOT NULL REFERENCES users(user_id),
        followee_id text NOT NULL REFERENCES users(user_id),
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (follower_id, followee_id),
        CHECK (follower_id <> followee_id)
    )""",
    """CREATE TABLE IF NOT EXISTS close_friends (
        owner_id text NOT NULL REFERENCES users(user_id),
        friend_id text NOT NULL REFERENCES users(user_id),
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner_id, friend_id)
    )""",
    """CREATE TABLE IF NOT EXISTS blocks (
        blocker_id text NOT NULL REFERENCES users(user_id),
        blocked_id text NOT NULL REFERENCES users(user_id),
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (blocker_id, blocked_id)
    )""",
    """CREATE TABLE IF NOT EXISTS videos (
        video_id text PRIMARY KEY,
        author_id text NOT NULL REFERENCES users(user_id),
        title text NOT NULL,
        description text,
        visibility text NOT NULL CHECK (visibility IN ('public','followers','close','private')),
        status text NOT NULL CHECK (status IN ('draft','scheduled','published','withdrawn','deleted')),
        duration_ms integer NOT NULL CHECK (duration_ms > 0),
        publish_at timestamptz,
        withdraw_at timestamptz,
        published_at timestamptz,
        withdrawn_at timestamptz,
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(),
        revision integer NOT NULL DEFAULT 1
    )""",
    """CREATE TABLE IF NOT EXISTS video_remix_sources (
        video_id text NOT NULL REFERENCES videos(video_id),
        source_video_id text NOT NULL REFERENCES videos(video_id),
        src_start_ms integer NOT NULL,
        src_end_ms integer NOT NULL,
        PRIMARY KEY (video_id, source_video_id)
    )""",
    """CREATE TABLE IF NOT EXISTS caption_versions (
        video_id text NOT NULL REFERENCES videos(video_id),
        lang text NOT NULL,
        version integer NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        created_by text,
        PRIMARY KEY (video_id, lang, version)
    )""",
    """CREATE TABLE IF NOT EXISTS cues (
        video_id text NOT NULL,
        lang text NOT NULL,
        version integer NOT NULL,
        cue_index integer NOT NULL,
        start_ms integer NOT NULL,
        end_ms integer NOT NULL,
        text text NOT NULL,
        PRIMARY KEY (video_id, lang, version, cue_index),
        FOREIGN KEY (video_id, lang, version) REFERENCES caption_versions(video_id, lang, version)
    )""",
    """CREATE TABLE IF NOT EXISTS caption_projection (
        video_id text NOT NULL,
        lang text NOT NULL,
        version integer NOT NULL,
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (video_id, lang)
    )""",
    """CREATE TABLE IF NOT EXISTS comments (
        comment_id text PRIMARY KEY,
        video_id text NOT NULL REFERENCES videos(video_id),
        author_id text NOT NULL REFERENCES users(user_id),
        parent_id text,
        body text,
        created_at timestamptz NOT NULL DEFAULT now(),
        deleted_at timestamptz
    )""",
    """CREATE TABLE IF NOT EXISTS reactions (
        user_id text NOT NULL REFERENCES users(user_id),
        video_id text NOT NULL REFERENCES videos(video_id),
        kind text NOT NULL CHECK (kind IN ('like','save')),
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (user_id, video_id, kind)
    )""",
    """CREATE TABLE IF NOT EXISTS video_counters (
        video_id text PRIMARY KEY REFERENCES videos(video_id),
        like_count integer NOT NULL DEFAULT 0,
        save_count integer NOT NULL DEFAULT 0,
        comment_count integer NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS user_counters (
        user_id text PRIMARY KEY REFERENCES users(user_id),
        follower_count integer NOT NULL DEFAULT 0,
        following_count integer NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS outbox (
        event_id text PRIMARY KEY,
        topic text NOT NULL,
        event_type text NOT NULL,
        aggregate_id text NOT NULL,
        payload jsonb NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        published_at timestamptz,
        attempts integer NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS processed_events (
        event_id text PRIMARY KEY,
        consumer text NOT NULL,
        event_type text NOT NULL,
        aggregate_id text NOT NULL,
        processed_at timestamptz NOT NULL DEFAULT now()
    )""",
    """CREATE TABLE IF NOT EXISTS event_projection (
        aggregate_id text PRIMARY KEY,
        last_event_id text NOT NULL,
        last_event_type text NOT NULL,
        total_events integer NOT NULL DEFAULT 0,
        updated_at timestamptz NOT NULL DEFAULT now()
    )""",
    """CREATE TABLE IF NOT EXISTS audit_log (
        seq bigserial PRIMARY KEY,
        actor_id text,
        action text NOT NULL,
        entity_type text NOT NULL,
        entity_id text NOT NULL,
        detail jsonb NOT NULL DEFAULT '{}'::jsonb,
        created_at timestamptz NOT NULL DEFAULT now(),
        prev_hash text NOT NULL,
        entry_hash text NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS appeals (
        appeal_id text PRIMARY KEY,
        user_id text NOT NULL,
        entity_type text NOT NULL,
        entity_id text NOT NULL,
        reason text NOT NULL,
        status text NOT NULL DEFAULT 'open',
        created_at timestamptz NOT NULL DEFAULT now(),
        resolved_at timestamptz,
        resolved_by text,
        resolution text
    )""",
    """CREATE TABLE IF NOT EXISTS system_state (
        key text PRIMARY KEY,
        value jsonb NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS migration_checkpoints (
        name text PRIMARY KEY,
        last_key text,
        rows_done integer NOT NULL DEFAULT 0,
        done boolean NOT NULL DEFAULT false,
        updated_at timestamptz NOT NULL DEFAULT now()
    )""",
    """CREATE TABLE IF NOT EXISTS migration_digest (
        run_id text NOT NULL,
        entity text NOT NULL,
        key text NOT NULL,
        digest text NOT NULL,
        PRIMARY KEY (run_id, entity, key)
    )""",
    """CREATE TABLE IF NOT EXISTS migration_quarantine (
        entity text NOT NULL,
        source_key text NOT NULL,
        reason text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (entity, source_key)
    )""",
]
