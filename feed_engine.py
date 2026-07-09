import time
from dataclasses import dataclass, field
from typing import Dict, List, Set, Optional


@dataclass
class User:
    user_id: str
    username: str
    is_celebrity: bool = False
    followers: Set[str] = field(default_factory=set)
    following: Set[str] = field(default_factory=set)


@dataclass
class Post:
    post_id: str
    author_id: str
    content: str
    timestamp: float = field(default_factory=time.time)


class MockDatabase:
    """Simulates PostgreSQL (Users & Follows) and Cassandra (Posts)."""

    def __init__(self):
        self.users: Dict[str, User] = {}
        self.posts: Dict[str, Post] = {}  # post_id -> Post
        self.user_posts: Dict[str, List[Post]] = {}  # user_id -> List[Post] (Cassandra clustered table)

    def save_user(self, user: User) -> None:
        self.users[user.user_id] = user

    def get_user(self, user_id: str) -> Optional[User]:
        return self.users.get(user_id)

    def save_post(self, post: Post) -> None:
        self.posts[post.post_id] = post
        if post.author_id not in self.user_posts:
            self.user_posts[post.author_id] = []
        self.user_posts[post.author_id].append(post)

    def get_post(self, post_id: str) -> Optional[Post]:
        return self.posts.get(post_id)

    def get_user_posts(self, user_id: str, limit: int = 100) -> List[Post]:
        """Gets user's personal timeline sorted by timestamp DESC."""
        posts = self.user_posts.get(user_id, [])
        sorted_posts = sorted(posts, key=lambda p: p.timestamp, reverse=True)
        return sorted_posts[:limit]


class MockRedisCache:
    """Simulates Redis Cluster: Feed cache, Post cache, and Profile cache."""

    def __init__(self, capacity: int = 500):
        self.capacity = capacity
        self.feed_caches: Dict[str, List[str]] = {}  # user_id -> List of post_id (Redis List)
        self.post_cache: Dict[str, Post] = {}  # post_id -> Post (Redis Hash)
        self.cache_hits = 0
        self.cache_misses = 0

    def add_to_feed_cache(self, user_id: str, post_id: str) -> None:
        if user_id not in self.feed_caches:
            self.feed_caches[user_id] = []
        # Prepend to represent reverse chronological feed (latest first)
        self.feed_caches[user_id].insert(0, post_id)
        # Cap cache size to simulate Redis memory management
        if len(self.feed_caches[user_id]) > self.capacity:
            self.feed_caches[user_id].pop()

    def get_feed_cache(self, user_id: str) -> List[str]:
        return self.feed_caches.get(user_id, [])

    def cache_post(self, post: Post) -> None:
        self.post_cache[post.post_id] = post

    def get_cached_post(self, post_id: str) -> Optional[Post]:
        if post_id in self.post_cache:
            self.cache_hits += 1
            return self.post_cache[post_id]
        else:
            self.cache_misses += 1
            return None


class MockKafkaQueue:
    """Simulates Message Queue (Kafka) containing PostCreated events."""

    def __init__(self):
        self.queue: List[Post] = []

    def publish_post_created(self, post: Post) -> None:
        self.queue.append(post)

    def poll_all(self) -> List[Post]:
        events = list(self.queue)
        self.queue.clear()
        return events


class NewsFeedEngine:
    """Combines all components to simulate the News Feed HLD system."""

    CELEBRITY_THRESHOLD = 5  # Low threshold for easy simulation testing

    def __init__(self):
        self.db = MockDatabase()
        self.cache = MockRedisCache()
        self.queue = MockKafkaQueue()
        self._timestamp_counter = 0.0

    def _get_timestamp(self) -> float:
        t = time.time()
        if t <= self._timestamp_counter:
            t = self._timestamp_counter + 0.001
        self._timestamp_counter = t
        return t

    def register_user(self, user_id: str, username: str, is_celebrity: bool = False) -> User:
        user = User(user_id=user_id, username=username, is_celebrity=is_celebrity)
        self.db.save_user(user)
        return user

    def follow_user(self, follower_id: str, following_id: str) -> None:
        follower = self.db.get_user(follower_id)
        following = self.db.get_user(following_id)
        if not follower or not following:
            raise ValueError("Follower or following user not found.")
        
        follower.following.add(following_id)
        following.followers.add(follower_id)

        # Sync operation: Pull following's posts to populate follower's feed cache (for non-celebrities)
        if not following.is_celebrity:
            posts = self.db.get_user_posts(following_id, limit=20)
            for post in reversed(posts):  # insert oldest first so latest ends up at top
                self.cache.add_to_feed_cache(follower_id, post.post_id)

    def create_post(self, author_id: str, post_id: str, content: str) -> Post:
        author = self.db.get_user(author_id)
        if not author:
            raise ValueError("Author not found.")
        
        post = Post(post_id=post_id, author_id=author_id, content=content, timestamp=self._get_timestamp())
        
        # 1. Write Path: Store in durable database
        self.db.save_post(post)
        
        # 2. Cache Path: Cache post metadata
        self.cache.cache_post(post)
        
        # 3. Queue Path: Asynchronously push event to Kafka
        self.queue.publish_post_created(post)
        
        return post

    def process_fanout_queue(self) -> int:
        """Simulates asynchronous Fanout Workers processing Kafka queue."""
        events = self.queue.poll_all()
        processed_count = 0
        
        for post in events:
            author = self.db.get_user(post.author_id)
            if not author:
                continue
            
            # Hybrid check: Only Push for Regular Users
            # If author is marked celebrity OR has followers >= threshold, skip Push (fanout-on-write)
            is_celebrity = author.is_celebrity or len(author.followers) >= self.CELEBRITY_THRESHOLD
            
            if not is_celebrity:
                # Push post to all active followers' feed caches
                for follower_id in author.followers:
                    self.cache.add_to_feed_cache(follower_id, post.post_id)
                    processed_count += 1
                    
        return processed_count

    def get_news_feed(self, user_id: str, limit: int = 10, cursor: Optional[float] = None) -> List[Post]:
        """Gets user's personalized news feed (Fanout-on-Read merge for celebrities)."""
        user = self.db.get_user(user_id)
        if not user:
            raise ValueError("User not found.")

        # 1. Fetch pre-computed posts from Redis Feed Cache (Non-celebrities push model)
        cached_post_ids = self.cache.get_feed_cache(user_id)
        
        # Resolve post details from Cache, fall back to DB on cache miss
        regular_posts = []
        for pid in cached_post_ids:
            post = self.cache.get_cached_post(pid)
            if not post:
                post = self.db.get_post(pid)
                if post:
                    self.cache.cache_post(post)  # write back
            if post:
                regular_posts.append(post)

        # 2. Pull model for followed celebrities
        celebrity_posts = []
        for following_id in user.following:
            following = self.db.get_user(following_id)
            if following and (following.is_celebrity or len(following.followers) >= self.CELEBRITY_THRESHOLD):
                # Pull celebrity's timeline directly from DB (or celebrity timeline cache)
                timeline = self.db.get_user_posts(following_id, limit=20)
                celebrity_posts.extend(timeline)

        # 3. Merge regular and celebrity posts
        all_posts = regular_posts + celebrity_posts
        
        # Deduplicate (if any double follows or caching overlap)
        unique_posts = {p.post_id: p for p in all_posts}.values()
        
        # Sort chronologically (latest first)
        sorted_posts = sorted(unique_posts, key=lambda p: p.timestamp, reverse=True)

        # Apply Cursor Pagination
        if cursor is not None:
            sorted_posts = [p for p in sorted_posts if p.timestamp < cursor]

        return sorted_posts[:limit]
