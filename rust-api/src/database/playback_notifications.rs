//! Playback-notification support: episode metadata for the webhook payload, the
//! per-user category toggles, the natural-completion heuristic, and the user
//! stats row the admin CLI must create.

use super::*;

/// Metadata for an episode (or YouTube video) and its owning podcast, used to
/// render notifications and to build the rich HTTP webhook payload. `show_name`
/// is the podcast name (YouTube channels are stored as podcasts).
#[derive(Debug, Clone)]
pub struct EpisodeNotificationInfo {
    pub title: String,
    pub show_name: String,
    pub duration: i32,
    pub episode_id: i32,
    pub episode_description: Option<String>,
    pub episode_url: Option<String>,
    pub episode_artwork: Option<String>,
    pub episode_pub_date: Option<String>,
    pub episode_guid: Option<String>,
    pub is_video: bool,
    pub is_youtube: bool,
    pub podcast_id: i32,
    pub podcast_author: Option<String>,
    pub podcast_artwork: Option<String>,
    pub podcast_feed_url: Option<String>,
    pub podcast_website_url: Option<String>,
    pub podcast_categories: Option<String>,
    pub podcast_explicit: Option<bool>,
}

/// Build [`EpisodeNotificationInfo`] from either dialect's row.
macro_rules! info_from_row {
    ($row:expr, $is_youtube:expr) => {
        EpisodeNotificationInfo {
            title: $row.try_get::<String, _>("title").unwrap_or_default(),
            show_name: $row.try_get::<String, _>("show_name").unwrap_or_default(),
            duration: $row.try_get::<i32, _>("duration").unwrap_or(0),
            episode_id: $row.try_get::<i32, _>("episode_id").unwrap_or(0),
            episode_description: $row.try_get("episode_description").ok().flatten(),
            episode_url: $row.try_get("episode_url").ok().flatten(),
            episode_artwork: $row.try_get("episode_artwork").ok().flatten(),
            episode_pub_date: $row
                .try_get::<Option<chrono::NaiveDateTime>, _>("episode_pub_date")
                .ok()
                .flatten()
                .map(|d| d.format("%Y-%m-%dT%H:%M:%S").to_string()),
            episode_guid: $row.try_get("episode_guid").ok().flatten(),
            is_video: if $is_youtube {
                true
            } else {
                $row.try_get::<bool, _>("is_video").unwrap_or(false)
            },
            is_youtube: $is_youtube,
            podcast_id: $row.try_get::<i32, _>("podcast_id").unwrap_or(0),
            podcast_author: $row.try_get("podcast_author").ok().flatten(),
            podcast_artwork: $row.try_get("podcast_artwork").ok().flatten(),
            podcast_feed_url: $row.try_get("podcast_feed_url").ok().flatten(),
            podcast_website_url: $row.try_get("podcast_website_url").ok().flatten(),
            podcast_categories: $row.try_get("podcast_categories").ok().flatten(),
            podcast_explicit: $row.try_get("podcast_explicit").ok().flatten(),
        }
    };
}

impl DatabasePool {
    /// Ensure a `UserStats` row exists for the user. `add_user` (web
    /// registration) inserts it, but the admin CLI also creates accounts, so it
    /// calls this to match.
    pub async fn ensure_user_stats(&self, user_id: i32) -> AppResult<()> {
        dialect_match!(self, {
            pg(pool) => {
                q::query(r#"INSERT INTO "UserStats" (userid) VALUES ($1) ON CONFLICT (userid) DO NOTHING"#)
                    .bind(user_id)
                    .execute(pool)
                    .await?;
            },
            mysql(pool) => {
                sqlx::query("INSERT IGNORE INTO UserStats (UserID) VALUES (?)")
                    .bind(user_id)
                    .execute(pool)
                    .await?;
            },
        });
        Ok(())
    }

    /// Fetch the user's notification category toggles as
    /// `(notify_new_content, notify_playback)`. A missing row means both are
    /// enabled, so existing users and lazily-created accounts keep the default
    /// behavior without any backfill.
    pub async fn get_notification_preferences(&self, user_id: i32) -> AppResult<(bool, bool)> {
        dialect_match!(self, {
            pg(pool) => {
                let row = q::query(
                    r#"SELECT notifynewcontent, notifyplayback
                       FROM "UserNotificationPreferences" WHERE userid = $1"#,
                )
                .bind(user_id)
                .fetch_optional(pool)
                .await?;

                match row {
                    Some(row) => Ok((
                        row.try_get::<bool, _>("notifynewcontent").unwrap_or(true),
                        row.try_get::<bool, _>("notifyplayback").unwrap_or(true),
                    )),
                    None => Ok((true, true)),
                }
            },
            mysql(pool) => {
                let row = sqlx::query(
                    "SELECT NotifyNewContent, NotifyPlayback
                     FROM UserNotificationPreferences WHERE UserID = ?",
                )
                .bind(user_id)
                .fetch_optional(pool)
                .await?;

                match row {
                    Some(row) => Ok((
                        row.try_get::<i8, _>("NotifyNewContent").map(|v| v != 0).unwrap_or(true),
                        row.try_get::<i8, _>("NotifyPlayback").map(|v| v != 0).unwrap_or(true),
                    )),
                    None => Ok((true, true)),
                }
            },
        })
    }

    /// Upsert the user's notification category toggles.
    pub async fn update_notification_preferences(
        &self,
        user_id: i32,
        notify_new_content: bool,
        notify_playback: bool,
    ) -> AppResult<bool> {
        let success = dialect_match!(self, {
            pg(pool) => {
                let result = q::query(
                    r#"INSERT INTO "UserNotificationPreferences" (userid, notifynewcontent, notifyplayback)
                       VALUES ($1, $2, $3)
                       ON CONFLICT (userid) DO UPDATE
                       SET notifynewcontent = $2, notifyplayback = $3, updated_at = CURRENT_TIMESTAMP"#,
                )
                .bind(user_id)
                .bind(notify_new_content)
                .bind(notify_playback)
                .execute(pool)
                .await?;
                result.rows_affected() > 0
            },
            mysql(pool) => {
                let result = sqlx::query(
                    "INSERT INTO UserNotificationPreferences (UserID, NotifyNewContent, NotifyPlayback)
                     VALUES (?, ?, ?)
                     ON DUPLICATE KEY UPDATE
                         NotifyNewContent = ?,
                         NotifyPlayback = ?",
                )
                .bind(user_id)
                .bind(notify_new_content)
                .bind(notify_playback)
                .bind(notify_new_content)
                .bind(notify_playback)
                .execute(pool)
                .await?;
                result.rows_affected() > 0
            },
        });

        Ok(success)
    }

    /// Title / show / duration used to render playback notifications. Returns
    /// `None` when the episode or video no longer exists (deleted mid-listen).
    pub async fn get_episode_notification_info(
        &self,
        episode_id: i32,
        is_youtube: bool,
    ) -> AppResult<Option<EpisodeNotificationInfo>> {
        dialect_match!(self, {
            pg(pool) => {
                let query = if is_youtube {
                    r#"SELECT yv.videoid AS episode_id, yv.videotitle AS title,
                              p.podcastname AS show_name,
                              COALESCE(yv.duration, 0) AS duration,
                              yv.videodescription AS episode_description,
                              yv.videourl AS episode_url,
                              yv.thumbnailurl AS episode_artwork,
                              yv.publishedat AS episode_pub_date,
                              yv.youtubevideoid AS episode_guid,
                              p.podcastid AS podcast_id, p.author AS podcast_author,
                              p.artworkurl AS podcast_artwork, p.feedurl AS podcast_feed_url,
                              p.websiteurl AS podcast_website_url,
                              p.categories AS podcast_categories, p.explicit AS podcast_explicit
                       FROM "YouTubeVideos" yv
                       JOIN "Podcasts" p ON yv.podcastid = p.podcastid
                       WHERE yv.videoid = $1"#
                } else {
                    r#"SELECT e.episodeid AS episode_id, e.episodetitle AS title,
                              p.podcastname AS show_name,
                              COALESCE(e.episodeduration, 0) AS duration,
                              e.episodedescription AS episode_description,
                              e.episodeurl AS episode_url,
                              e.episodeartwork AS episode_artwork,
                              e.episodepubdate AS episode_pub_date,
                              e.episodeguid AS episode_guid,
                              e.is_video AS is_video,
                              p.podcastid AS podcast_id, p.author AS podcast_author,
                              p.artworkurl AS podcast_artwork, p.feedurl AS podcast_feed_url,
                              p.websiteurl AS podcast_website_url,
                              p.categories AS podcast_categories, p.explicit AS podcast_explicit
                       FROM "Episodes" e
                       JOIN "Podcasts" p ON e.podcastid = p.podcastid
                       WHERE e.episodeid = $1"#
                };

                let row = q::query(query).bind(episode_id).fetch_optional(pool).await?;
                Ok(row.map(|row| info_from_row!(row, is_youtube)))
            },
            mysql(pool) => {
                let query = if is_youtube {
                    "SELECT yv.VideoID AS episode_id, yv.VideoTitle AS title,
                            p.PodcastName AS show_name,
                            COALESCE(yv.Duration, 0) AS duration,
                            yv.VideoDescription AS episode_description,
                            yv.VideoURL AS episode_url,
                            yv.ThumbnailURL AS episode_artwork,
                            yv.PublishedAt AS episode_pub_date,
                            yv.YouTubeVideoID AS episode_guid,
                            p.PodcastID AS podcast_id, p.Author AS podcast_author,
                            p.ArtworkURL AS podcast_artwork, p.FeedURL AS podcast_feed_url,
                            p.WebsiteURL AS podcast_website_url,
                            p.Categories AS podcast_categories, p.Explicit AS podcast_explicit
                     FROM YouTubeVideos yv
                     JOIN Podcasts p ON yv.PodcastID = p.PodcastID
                     WHERE yv.VideoID = ?"
                } else {
                    "SELECT e.EpisodeID AS episode_id, e.EpisodeTitle AS title,
                            p.PodcastName AS show_name,
                            COALESCE(e.EpisodeDuration, 0) AS duration,
                            e.EpisodeDescription AS episode_description,
                            e.EpisodeURL AS episode_url,
                            e.EpisodeArtwork AS episode_artwork,
                            e.EpisodePubDate AS episode_pub_date,
                            e.EpisodeGUID AS episode_guid,
                            e.IsVideo AS is_video,
                            p.PodcastID AS podcast_id, p.Author AS podcast_author,
                            p.ArtworkURL AS podcast_artwork, p.FeedURL AS podcast_feed_url,
                            p.WebsiteURL AS podcast_website_url,
                            p.Categories AS podcast_categories, p.Explicit AS podcast_explicit
                     FROM Episodes e
                     JOIN Podcasts p ON e.PodcastID = p.PodcastID
                     WHERE e.EpisodeID = ?"
                };

                let row = sqlx::query(query).bind(episode_id).fetch_optional(pool).await?;
                Ok(row.map(|row| info_from_row!(row, is_youtube)))
            },
        })
    }

    /// True when the user's stored listen of this episode looks like a natural
    /// playback completion rather than a manual "mark played": the history row
    /// was touched within the last 10 minutes and the stored position is either
    /// at least 90% through, or (for episodes longer than 10 minutes) within two
    /// minutes of the end — clients only report every 15-30s, so the final
    /// stored position can trail the true end. The long-episode guard keeps the
    /// absolute window from misfiring on short clips. Bulk/sync completions never
    /// call this (they hit `mark_episode_completed` directly), so they stay
    /// silent.
    pub async fn is_recent_near_end_completion(
        &self,
        user_id: i32,
        episode_id: i32,
        is_youtube: bool,
    ) -> AppResult<bool> {
        let cutoff = chrono::Utc::now().naive_utc() - chrono::Duration::minutes(10);
        let natural = dialect_match!(self, {
            pg(pool) => {
                let query = if is_youtube {
                    r#"SELECT (uvh.listenduration >= yv.duration * 0.9
                               OR (yv.duration > 600
                                   AND yv.duration - uvh.listenduration <= 120)) AS natural
                       FROM "UserVideoHistory" uvh
                       JOIN "YouTubeVideos" yv ON uvh.videoid = yv.videoid
                       WHERE uvh.userid = $1 AND uvh.videoid = $2
                         AND COALESCE(yv.duration, 0) > 0
                         AND uvh.listendate >= $3
                       LIMIT 1"#
                } else {
                    r#"SELECT (ueh.listenduration >= e.episodeduration * 0.9
                               OR (e.episodeduration > 600
                                   AND e.episodeduration - ueh.listenduration <= 120)) AS natural
                       FROM "UserEpisodeHistory" ueh
                       JOIN "Episodes" e ON ueh.episodeid = e.episodeid
                       WHERE ueh.userid = $1 AND ueh.episodeid = $2
                         AND COALESCE(e.episodeduration, 0) > 0
                         AND ueh.listendate >= $3
                       LIMIT 1"#
                };

                q::query(query)
                    .bind(user_id)
                    .bind(episode_id)
                    .bind(cutoff)
                    .fetch_optional(pool)
                    .await?
                    .map(|row| row.try_get::<bool, _>("natural").unwrap_or(false))
                    .unwrap_or(false)
            },
            mysql(pool) => {
                let query = if is_youtube {
                    "SELECT (uvh.ListenDuration >= yv.Duration * 0.9
                             OR (yv.Duration > 600
                                 AND yv.Duration - uvh.ListenDuration <= 120)) AS natural
                     FROM UserVideoHistory uvh
                     JOIN YouTubeVideos yv ON uvh.VideoID = yv.VideoID
                     WHERE uvh.UserID = ? AND uvh.VideoID = ?
                       AND COALESCE(yv.Duration, 0) > 0
                       AND uvh.ListenDate >= ?
                     LIMIT 1"
                } else {
                    "SELECT (ueh.ListenDuration >= e.EpisodeDuration * 0.9
                             OR (e.EpisodeDuration > 600
                                 AND e.EpisodeDuration - ueh.ListenDuration <= 120)) AS natural
                     FROM UserEpisodeHistory ueh
                     JOIN Episodes e ON ueh.EpisodeID = e.EpisodeID
                     WHERE ueh.UserID = ? AND ueh.EpisodeID = ?
                       AND COALESCE(e.EpisodeDuration, 0) > 0
                       AND ueh.ListenDate >= ?
                     LIMIT 1"
                };

                sqlx::query(query)
                    .bind(user_id)
                    .bind(episode_id)
                    .bind(cutoff)
                    .fetch_optional(pool)
                    .await?
                    // MySQL boolean expressions come back as BIGINT, not TINYINT.
                    .map(|row| row.try_get::<i64, _>("natural").map(|v| v != 0).unwrap_or(false))
                    .unwrap_or(false)
            },
        });

        Ok(natural)
    }
}
