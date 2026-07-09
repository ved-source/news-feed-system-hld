# News Feed System: High-Level Design (HLD) & Technical Design Document

This document outlines the architecture, database schema, API design, and trade-offs for a News Feed System capable of serving millions of active users and handling billions of posts with sub-500ms latency.

---

## 1. System Architecture

```mermaid
flowchart TB
    %% Client Tier
    subgraph Clients["Client Tier"]
        Web["Web App"]
        Mobile["Mobile App"]
    end

    %% Edge Tier
    subgraph Edge["Edge & Security"]
        DNS["Route 53 DNS"]
        CDN["Cloudflare CDN (Static & Media Content)"]
        LB["Nginx Load Balancer / API Gateway"]
    end

    %% Web & App Tier
    subgraph AppTier["Application Services (Microservices)"]
        UserService["User Service (Auth & Profile)"]
        PostService["Post Service (Write/Delete)"]
        FollowService["Follow Service (Graph)"]
        FeedService["Feed Generation Service (Read)"]
        NotificationService["Notification Service"]
    end

    %% Message Queue & Workers
    subgraph AsyncProcessing["Asynchronous Processing"]
        MQ["Apache Kafka (Message Queue)"]
        FanoutWorkers["Fanout Workers (Push Model)"]
    end

    %% Cache Tier
    subgraph Caching["Caching Tier (Redis Cluster)"]
        ProfileCache["User Profile Cache"]
        PostCache["Post Content Cache"]
        FeedCache["User Feed Cache (Active Users)"]
    end

    %% Database Tier
    subgraph Storage["Storage Tier"]
        UserDB[("PostgreSQL\n(User & Follows DB)")]
        PostDB[("Cassandra\n(Posts & Metadata)")]
        MediaStorage[("Amazon S3\n(Blob Storage)")]
    end

    %% Core Connections
    Web & Mobile --> DNS
    DNS --> CDN & LB
    LB --> UserService & PostService & FollowService & FeedService
    
    %% Service DB Interactions
    UserService --> ProfileCache --> UserDB
    FollowService --> UserDB
    PostService --> PostCache & PostDB
    PostService --> MediaStorage
    PostService --> MQ
    
    %% Async interactions
    MQ --> FanoutWorkers
    FanoutWorkers --> FeedCache
    FollowService --> MQ
    
    %% Feed Retrieval Path
    FeedService --> FeedCache
    FeedService --> FollowService
    FeedService --> PostCache
    FeedService --> PostDB
```

---

## 2. Component Descriptions & Responsibilities

1.  **API Gateway / Load Balancer:**
    *   Acts as the single entry point. Handles SSL termination, rate limiting, authentication headers checking, and routes requests to corresponding microservices.
2.  **User Service:**
    *   Manages user registration, authentication (JWT), and user profiles. Caches active profile metadata in Redis for fast feed rendering.
3.  **Post Service:**
    *   Handles creation, deletion, and retrieval of posts. When a post is created with media, it uploads media to Object Storage (S3) and stores the metadata in Cassandra. It pushes a `PostCreated` event to Apache Kafka for asynchronous feed generation.
4.  **Follow Service:**
    *   Manages the user follow/unfollow social graph. Stores relationships in a relational database or graph database (e.g. Neo4j).
5.  **Feed Generation Service:**
    *   Serves the personalized news feed to users. It fetches feed structures from the Redis Feed Cache, resolves post details from the Post Cache, merges celebrity posts on-the-fly (Fanout-on-Read), and returns the results.
6.  **Fanout Workers:**
    *   Asynchronous workers consuming `PostCreated` events from Kafka. For non-celebrity creators, workers lookup their followers list and push the new post ID into each follower's active Feed Cache in Redis.
7.  **Apache Kafka (Message Queue):**
    *   Decouples the write path from the feed generation path. Ensures durability and scales write throughput during peak traffic spikes.

---

## 3. Feed Generation Strategy: Push vs. Pull vs. Hybrid

A critical choice in News Feed design is how posts propagate from authors to followers.

### Comparison Matrix

| Aspect | Fanout-on-Write (Push Model) | Fanout-on-Read (Pull Model) | Hybrid Model (Proposed) |
|---|---|---|---|
| **Mechanism** | Write new post ID directly to all followers' feed caches immediately. | Do nothing on write. On read, fetch all followings, pull posts, and merge. | Push for regular users. Pull for celebrities. Merge both lists on read. |
| **Write Latency** | **High** (Write amplification: 1 post $\times$ $N$ followers writes). | **Low** (Simple 1 DB write). | **Optimized** (Low writes for high-follower users). |
| **Read Latency** | **Low** (Simple lookup in Redis Feed Cache). | **High** (Fetching $N$ creators' posts and sorting). | **Low** (Fast lookup + merging a few celebrity lists). |
| **Storage Cost** | High (Feed caches populated for everyone). | Low (No duplicate feed caches needed). | Balanced (Feed caches only for active users). |

### Hybrid Strategy for Celebrity Handling
To avoid the "Celebrity Problem" (where a user with 50M followers causes 50M writes on a single post, lagging the message queues), we implement a **Hybrid Approach**:
1.  **Regular Users (Followers < 25,000):** Use **Push**. When they post, their post ID is pushed into their followers' Redis feed caches.
2.  **Celebrity Users (Followers $\ge$ 25,000):** Use **Pull**. When a celebrity posts, we do not fan out. Instead, the post is saved only in the celebrity's timeline.
3.  **Feed Compilation (On Read):** When a user requests their feed:
    *   We fetch their pre-computed Feed Cache (containing regular users' posts).
    *   We query the Follow Service for any celebrities the user follows.
    *   We pull the latest posts from those celebrities' timelines.
    *   We merge and sort the regular posts and celebrity posts chronologically.

---

## 4. Caching Strategy & Cache Invalidation

To meet the sub-500ms latency requirement, a multi-tier caching strategy using Redis is employed.

```mermaid
flowchart LR
    Client["Client Request"] --> CDN["CDN (Media / Images)"]
    Client --> API["Feed Service"]
    API --> Redis["Redis Feed Cache"]
    Redis -- "Cache Miss" --> DB["NoSQL / SQL DBs"]
    DB --> Redis
```

### 1. Cached Data Types
*   **User Feed Cache (Redis Lists/Sorted Sets):** Stores the list of post IDs for each active user's feed, capped at 500 items. Key: `user:feed:<user_id>`.
*   **Post Cache (Redis Hashes):** Stores post details (ID, author_id, content, media_urls, timestamp) for rapid lookup. Key: `post:<post_id>`.
*   **User Profile Cache (Redis String/JSON):** Stores basic profile data (username, avatar url). Key: `user:profile:<user_id>`.

### 2. Caching Policies
*   **Active User Caching:** We only maintain feed caches for *active* users (users logged in within the last 7 days). Inactive users' caches are evicted to save memory.
*   **Eviction Policy:** **Volatile-LRU (Least Recently Used)** for post caches, and **No-eviction** for active feed lists (manually managed).
*   **Time-To-Live (TTL):** Post Cache TTL is set to 7 days. User Feed Cache of active users is updated dynamically and capped at 500 records.

### 3. Cache Invalidation
*   **Write-Through / Write-Aside for Posts:** When a post is edited or deleted, the Post Service updates/deletes it in the Cassandra DB and deletes the corresponding key from the Redis Post Cache.
*   **On Follow/Unfollow:** When user $A$ follows user $B$, we pull $B$'s latest posts and merge them into $A$'s feed cache. On unfollow, we remove all post IDs belonging to $B$ from $A$'s feed cache.

---

## 5. Database Schema Design

### 1. Relational Database (SQL - PostgreSQL)
*Best for transactional consistency, user profiles, and graph relations (follows).*

#### Users Table
```sql
CREATE TABLE users (
    user_id VARCHAR(64) PRIMARY KEY,
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    is_celebrity BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX idx_users_username ON users(username);
```

#### Follows Table
```sql
CREATE TABLE follows (
    follower_id VARCHAR(64) REFERENCES users(user_id),
    following_id VARCHAR(64) REFERENCES users(user_id),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (follower_id, following_id)
);
CREATE INDEX idx_follows_following ON follows(following_id);
```

### 2. NoSQL Database (Cassandra / MongoDB)
*Best for high write-throughput of posts and horizontal scaling.*

#### Posts Table (Cassandra Dialect)
```cql
CREATE TABLE posts (
    post_id uuid,
    author_id text,
    content text,
    media_links list<text>,
    created_at timestamp,
    updated_at timestamp,
    PRIMARY KEY (author_id, created_at)
) WITH CLUSTERING ORDER BY (created_at DESC);
```
*Note: Sharded by `author_id` (Partition Key) and ordered by `created_at` (Clustering Key) to allow extremely fast retrieval of a specific user's timeline.*

### 3. Engagement Database (NoSQL Key-Value / Wide Column)
*Scales counter increments for likes/comments/shares.*

#### Engagement Counters Table
```cql
CREATE TABLE engagement_counters (
    post_id uuid PRIMARY KEY,
    like_count counter,
    comment_count counter,
    share_count counter
);
```

---

## 6. API Design (RESTful)

### 1. Posts API
*   **Create Post:** `POST /api/v1/posts`
    *   **Payload:** `{ "content": "Hello world", "media": ["s3://bucket/image.jpg"] }`
    *   **Response:** `201 Created` with post details.
*   **Read Post:** `GET /api/v1/posts/{post_id}`
    *   **Response:** `200 OK` with post metadata.
*   **Delete Post:** `DELETE /api/v1/posts/{post_id}`
    *   **Response:** `204 No Content`.

### 2. Social Graph API
*   **Follow User:** `POST /api/v1/users/{user_id}/follow`
    *   **Response:** `200 OK`.
*   **Unfollow User:** `POST /api/v1/users/{user_id}/unfollow`
    *   **Response:** `200 OK`.

### 3. News Feed API
*   **Get Feed:** `GET /api/v1/feed`
    *   **Query Parameters:**
        *   `limit`: Integer (default 20, max 50)
        *   `cursor`: String (timestamp/ID of the last post in the previous page for cursor-based pagination)
    *   **Response:**
        ```json
        {
          "data": [
            { "post_id": "uuid", "author": "Alice", "content": "Hi!", "likes": 42, "created_at": "2026-07-09T12:00:00Z" }
          ],
          "next_cursor": "1720524000_uuid"
        }
        ```

---

## 7. Scalability, Latency & Reliability Strategies

### Read-Heavy vs. Write-Heavy
*   Read-to-write ratio is estimated at **100:1**. We optimize reads by serving pre-computed news feeds directly from Redis.
*   Write paths are offloaded to **Kafka** to return success to the user immediately, while database updates and fan-out are processed asynchronously.

### Database Sharding & Replication
*   **PostgreSQL (Users & Follows):** Partitioned using Consistent Hashing on `user_id`. Master-Slave replication setup with read-replicas handling follow queries.
*   **Cassandra (Posts):** Automatically sharded across a ring cluster based on `author_id`. Replicated with a Replication Factor of 3 across availability zones for high availability.

### Traffic Spikes & Fault Tolerance
*   **Rate Limiting:** Implemented at the API Gateway using the Token Bucket algorithm (backed by Redis) to prevent scraping or DDOS.
*   **Circuit Breakers:** Implemented in the Feed Service using Hystrix or resilience4j. If the Redis cache fails, the service falls back to a database pull query (with strict limits) or returns a cached fallback feed to prevent cascading failures.
*   **Graceful Degradation:** During high load, the system drops optional features like "recommended users" or "real-time view counts" to conserve CPU cycles for core feed generation.
