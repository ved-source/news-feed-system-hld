import time
from feed_engine import NewsFeedEngine


class Colors:
    HEADER = '\033[95m'
    BLUE = '\033[94m'
    CYAN = '\033[96m'
    GREEN = '\033[92m'
    WARNING = '\033[93m'
    FAIL = '\033[91m'
    ENDC = '\033[0m'
    BOLD = '\033[1m'


def log_step(title: str):
    print(f"\n{Colors.BOLD}{Colors.BLUE}=== {title} ==={Colors.ENDC}")


def log_success(msg: str):
    print(f"{Colors.GREEN}[SUCCESS] {msg}{Colors.ENDC}")


def log_info(msg: str):
    print(f"{Colors.CYAN}[INFO] {msg}{Colors.ENDC}")


def main():
    print(f"{Colors.BOLD}{Colors.HEADER}====================================================")
    print("      NEWS FEED SYSTEM HLD SIMULATOR (BACKEND)")
    print(f"===================================================={Colors.ENDC}")

    engine = NewsFeedEngine()

    # 1. Register Users
    log_step("1. Registering Users")
    alice = engine.register_user("U1", "Alice")
    bob = engine.register_user("U2", "Bob")
    eve = engine.register_user("U3", "Eve")
    taylor = engine.register_user("U4", "TaylorSwift", is_celebrity=True)
    elon = engine.register_user("U5", "ElonMusk", is_celebrity=True)

    log_success("Registered regular users: Alice, Bob, Eve")
    log_success("Registered celebrity users (Pull Model): TaylorSwift, ElonMusk")

    # 2. Establish Social Graph (Followers)
    log_step("2. Creating Follow Relationships")
    engine.follow_user("U1", "U2")  # Alice follows Bob
    engine.follow_user("U1", "U4")  # Alice follows TaylorSwift (Celeb)
    engine.follow_user("U2", "U5")  # Bob follows ElonMusk (Celeb)
    engine.follow_user("U3", "U1")  # Eve follows Alice
    engine.follow_user("U3", "U5")  # Eve follows ElonMusk (Celeb)

    log_success("Follow relationships established.")
    log_info(f"Alice (U1) follows: {alice.following}")
    log_info(f"TaylorSwift (U4) followers: {taylor.followers}")

    # 3. Create Content & Asynchronous Kafka Queueing
    log_step("3. Creating Posts (Kafka Queueing)")
    p1 = engine.create_post("U2", "P1", "Bob: Hello everyone, just coded a news feed service!")
    time.sleep(0.01)
    p2 = engine.create_post("U4", "P2", "TaylorSwift: Rehearsing for the new music video!")
    time.sleep(0.01)
    p3 = engine.create_post("U5", "P3", "ElonMusk: Starship launch scheduled for tomorrow.")
    time.sleep(0.01)
    p4 = engine.create_post("U1", "P4", "Alice: Designing complex high level systems today.")

    log_info(f"Kafka Message Queue size: {len(engine.queue.queue)} events waiting.")
    for event in engine.queue.queue:
        print(f"  - Event [PostCreated]: Post {event.post_id} by {event.author_id}")

    # 4. Asynchronous Fanout Processing
    log_step("4. Processing Fanout Workers (Push Model for Regular Users)")
    # Non-celebrities (Alice, Bob) will fanout. Celebrities (Taylor, Elon) will be skipped.
    fanned_out_count = engine.process_fanout_queue()
    log_success(f"Fanout Workers processed Kafka events. Pushed to {fanned_out_count} followers' Redis feed caches.")
    
    log_info(f"Alice's Redis Feed Cache (regular followers posts): {engine.cache.get_feed_cache('U1')}")
    log_info(f"Bob's Redis Feed Cache: {engine.cache.get_feed_cache('U2')}")
    log_info(f"Eve's Redis Feed Cache: {engine.cache.get_feed_cache('U3')}")

    # 5. Fetch News Feed (Hybrid Generation - Push + Pull)
    log_step("5. Compiling News Feed for Alice (Hybrid Merge)")
    # Alice follows Bob (Regular - pushed to cache) and TaylorSwift (Celebrity - pulled on read)
    feed_alice = engine.get_news_feed("U1")
    log_success(f"Successfully generated feed for Alice. Post list (Chronological):")
    for post in feed_alice:
        print(f"  [{post.timestamp}] Post {post.post_id} by {post.author_id}: \"{post.content}\"")

    log_step("6. Compiling News Feed for Eve (Hybrid Merge)")
    # Eve follows Alice (Regular - pushed to cache) and ElonMusk (Celebrity - pulled on read)
    feed_eve = engine.get_news_feed("U3")
    log_success(f"Successfully generated feed for Eve. Post list (Chronological):")
    for post in feed_eve:
        print(f"  [{post.timestamp}] Post {post.post_id} by {post.author_id}: \"{post.content}\"")

    # 7. Check Cache Performance Stats
    log_step("7. Cache Performance Metrics")
    log_info(f"Redis Cache Hits: {engine.cache.cache_hits}")
    log_info(f"Redis Cache Misses: {engine.cache.cache_misses}")
    total_requests = engine.cache.cache_hits + engine.cache.cache_misses
    hit_rate = (engine.cache.cache_hits / total_requests * 100) if total_requests > 0 else 0
    log_success(f"Redis Hit Rate: {hit_rate:.1f}%")

    print(f"\n{Colors.BOLD}{Colors.HEADER}====================================================")
    print("             DEMONSTRATION COMPLETED SUCCESSFULLY")
    print(f"===================================================={Colors.ENDC}")


if __name__ == "__main__":
    main()
