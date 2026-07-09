import unittest
import time
from feed_engine import NewsFeedEngine, Post


class TestNewsFeedEngine(unittest.TestCase):

    def setUp(self):
        self.engine = NewsFeedEngine()

    def test_user_registration_and_follow(self):
        u1 = self.engine.register_user("U1", "Alice")
        u2 = self.engine.register_user("U2", "Bob")
        
        self.engine.follow_user("U1", "U2")
        self.assertIn("U2", u1.following)
        self.assertIn("U1", u2.followers)

    def test_post_creation_publishes_to_queue(self):
        self.engine.register_user("U1", "Alice")
        p = self.engine.create_post("U1", "P1", "Hello from Alice!")
        
        # Verify it's in DB
        self.assertEqual(self.engine.db.get_post("P1"), p)
        # Verify it's in cache
        self.assertEqual(self.engine.cache.get_cached_post("P1"), p)
        # Verify it's in Kafka Queue
        self.assertEqual(len(self.engine.queue.queue), 1)

    def test_fanout_push_vs_pull_hybrid(self):
        # 1. Regular User: Push Model
        alice = self.engine.register_user("U1", "Alice")
        bob = self.engine.register_user("U2", "Bob")
        self.engine.follow_user("U2", "U1")  # Bob follows Alice
        
        # Alice posts (Regular user)
        self.engine.create_post("U1", "P1", "Alice's first post")
        
        # Process fanout
        fanned_out = self.engine.process_fanout_queue()
        self.assertEqual(fanned_out, 1)  # 1 push write to Bob's cache
        
        # Verify P1 is in Bob's Redis Feed Cache
        self.assertIn("P1", self.engine.cache.get_feed_cache("U2"))

        # 2. Celebrity User: Pull Model (exceeds CELEBRITY_THRESHOLD)
        celebrity = self.engine.register_user("U3", "CelebrityUser", is_celebrity=True)
        self.engine.follow_user("U2", "U3")  # Bob follows Celebrity
        
        # Celebrity posts
        self.engine.create_post("U3", "P2", "My celebrity status update")
        
        # Process fanout (should skip pushing P2 because author is a celebrity)
        fanned_out = self.engine.process_fanout_queue()
        self.assertEqual(fanned_out, 0)
        
        # Verify P2 is NOT in Bob's Redis Feed Cache (push skipped)
        self.assertNotIn("P2", self.engine.cache.get_feed_cache("U2"))
        
        # 3. Feed Generation: Pull & Merge
        # Fetching Bob's news feed should pull P2 and merge it with P1 chronologically
        feed = self.engine.get_news_feed("U2")
        self.assertEqual(len(feed), 2)
        self.assertEqual(feed[0].post_id, "P2")  # P2 is latest
        self.assertEqual(feed[1].post_id, "P1")

    def test_cursor_pagination(self):
        alice = self.engine.register_user("U1", "Alice")
        bob = self.engine.register_user("U2", "Bob")
        self.engine.follow_user("U2", "U1")
        
        p1 = self.engine.create_post("U1", "P1", "First")
        time.sleep(0.01)
        p2 = self.engine.create_post("U1", "P2", "Second")
        time.sleep(0.01)
        p3 = self.engine.create_post("U1", "P3", "Third")
        
        self.engine.process_fanout_queue()
        
        # Feed without cursor
        feed = self.engine.get_news_feed("U2", limit=2)
        self.assertEqual(len(feed), 2)
        self.assertEqual(feed[0].post_id, "P3")
        self.assertEqual(feed[1].post_id, "P2")
        
        # Feed using cursor of P3 (gets older posts: p2 and p1)
        cursor_time = p3.timestamp
        feed_page2 = self.engine.get_news_feed("U2", limit=2, cursor=cursor_time)
        self.assertEqual(len(feed_page2), 2)
        self.assertEqual(feed_page2[0].post_id, "P2")
        self.assertEqual(feed_page2[1].post_id, "P1")


if __name__ == "__main__":
    unittest.main()
