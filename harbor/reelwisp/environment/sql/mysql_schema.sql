-- ReelWisp legacy MySQL 8 schema (fictional short-video community, migration source).
CREATE TABLE IF NOT EXISTS users (
  user_id VARCHAR(40) PRIMARY KEY,
  handle VARCHAR(80) NOT NULL,
  display_name VARCHAR(160),
  bio VARCHAR(255),
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS videos (
  video_id VARCHAR(40) PRIMARY KEY,
  author_id VARCHAR(40) NOT NULL,
  title VARCHAR(200) NOT NULL,
  description TEXT,
  visibility VARCHAR(16) NOT NULL,
  status VARCHAR(16) NOT NULL,
  duration_ms INT NOT NULL,
  publish_at DATETIME NULL,
  withdraw_at DATETIME NULL,
  published_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_videos_author (author_id),
  KEY idx_videos_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS captions (
  caption_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  video_id VARCHAR(40) NOT NULL,
  lang VARCHAR(16) NOT NULL,
  version INT NOT NULL,
  cue_index INT NOT NULL,
  start_ms INT NOT NULL,
  end_ms INT NOT NULL,
  `text` VARCHAR(500) NOT NULL,
  created_at DATETIME NOT NULL,
  KEY idx_captions_video (video_id, lang, version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS comments (
  comment_id VARCHAR(40) PRIMARY KEY,
  video_id VARCHAR(40) NOT NULL,
  author_id VARCHAR(40) NOT NULL,
  parent_id VARCHAR(40) NULL,
  body TEXT,
  created_at DATETIME NOT NULL,
  KEY idx_comments_video (video_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Intentionally no primary key on legacy likes/follows/blocks: the old site wrote duplicates.
CREATE TABLE IF NOT EXISTS likes (
  user_id VARCHAR(40) NOT NULL,
  video_id VARCHAR(40) NOT NULL,
  created_at DATETIME NOT NULL,
  KEY idx_likes_user (user_id),
  KEY idx_likes_video (video_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS follows (
  follower_id VARCHAR(40) NOT NULL,
  followee_id VARCHAR(40) NOT NULL,
  created_at DATETIME NOT NULL,
  KEY idx_follows_a (follower_id),
  KEY idx_follows_b (followee_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS blocks (
  blocker_id VARCHAR(40) NOT NULL,
  blocked_id VARCHAR(40) NOT NULL,
  created_at DATETIME NOT NULL,
  KEY idx_blocks_a (blocker_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS legacy_state (
  id INT PRIMARY KEY,
  read_only TINYINT NOT NULL DEFAULT 0
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
