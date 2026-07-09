// ----------------------------------------------------
// News Feed Simulation Engine (JavaScript Implementation)
// ----------------------------------------------------

class User {
    constructor(userId, username, isCelebrity = false) {
        this.userId = userId;
        this.username = username;
        this.isCelebrity = isCelebrity;
        this.followers = new Set();
        this.following = new Set();
    }
}

class Post {
    constructor(postId, authorId, authorName, content, isCelebrity = false) {
        this.postId = postId;
        this.authorId = authorId;
        this.authorName = authorName;
        this.content = content;
        this.isCelebrity = isCelebrity;
        this.timestamp = Date.now();
    }
}

class MockDatabase {
    constructor() {
        this.users = {};
        this.posts = {};
        this.userPosts = {}; // userId -> array of posts
    }

    saveUser(user) {
        this.users[user.userId] = user;
    }

    getUser(userId) {
        return this.users[userId];
    }

    savePost(post) {
        this.posts[post.postId] = post;
        if (!this.userPosts[post.authorId]) {
            this.userPosts[post.authorId] = [];
        }
        this.userPosts[post.authorId].push(post);
    }

    getPost(postId) {
        return this.posts[postId];
    }

    getUserPosts(userId, limit = 100) {
        const posts = this.userPosts[userId] || [];
        return [...posts].sort((a, b) => b.timestamp - a.timestamp).slice(0, limit);
    }
}

class MockRedisCache {
    constructor() {
        this.feedCaches = {}; // userId -> array of postIds
        this.postCache = {};  // postId -> Post object
        this.hits = 0;
        this.misses = 0;
    }

    addToFeedCache(userId, postId) {
        if (!this.feedCaches[userId]) {
            this.feedCaches[userId] = [];
        }
        // Prepend (latest first)
        this.feedCaches[userId].unshift(postId);
        // Cap at 15 items for visual representation limits
        if (this.feedCaches[userId].length > 15) {
            this.feedCaches[userId].pop();
        }
    }

    removeFromFeedCacheOfFollowers(followerId, authorId) {
        if (this.feedCaches[followerId]) {
            // Remove any post IDs belonging to the unfollowed user
            this.feedCaches[followerId] = this.feedCaches[followerId].filter(pid => {
                const post = this.postCache[pid];
                return post ? post.authorId !== authorId : true;
            });
        }
    }

    getFeedCache(userId) {
        return this.feedCaches[userId] || [];
    }

    cachePost(post) {
        this.postCache[post.postId] = post;
    }

    getCachedPost(postId) {
        if (this.postCache[postId]) {
            this.hits++;
            return { post: this.postCache[postId], hit: true };
        } else {
            this.misses++;
            return { post: null, hit: false };
        }
    }
}

class MockKafkaQueue {
    constructor() {
        this.queue = [];
    }

    publishPostCreated(post) {
        this.queue.push(post);
    }

    pollAll() {
        const events = [...this.queue];
        this.queue = [];
        return events;
    }
}

class NewsFeedEngine {
    constructor() {
        this.db = new MockDatabase();
        this.cache = new MockRedisCache();
        this.queue = new MockKafkaQueue();
        this.celebrityThreshold = 3; // Lower threshold for demonstration
    }

    registerUser(userId, username, isCelebrity = false) {
        const user = new User(userId, username, isCelebrity);
        this.db.saveUser(user);
        return user;
    }

    followUser(followerId, followingId) {
        const follower = this.db.getUser(followerId);
        const following = this.db.getUser(followingId);
        if (!follower || !following) return;

        follower.following.add(followingId);
        following.followers.add(followerId);

        // Sync operation: pull existing regular user posts into follower's cache
        const isCeleb = following.isCelebrity || following.followers.size >= this.celebrityThreshold;
        if (!isCeleb) {
            const posts = this.db.getUserPosts(followingId, 5);
            // Add in reverse order so latest is on top
            [...posts].reverse().forEach(post => {
                this.cache.cachePost(post);
                this.cache.addToFeedCache(followerId, post.postId);
            });
        }
    }

    unfollowUser(followerId, followingId) {
        const follower = this.db.getUser(followerId);
        const following = this.db.getUser(followingId);
        if (!follower || !following) return;

        follower.following.delete(followingId);
        following.followers.delete(followerId);

        // Clean cache
        this.cache.removeFromFeedCacheOfFollowers(followerId, followingId);
    }

    createPost(authorId, postId, content) {
        const author = this.db.getUser(authorId);
        if (!author) return null;

        const isCeleb = author.isCelebrity || author.followers.size >= this.celebrityThreshold;
        const post = new Post(postId, authorId, author.username, content, isCeleb);
        
        this.db.savePost(post);
        this.cache.cachePost(post);
        this.queue.publishPostCreated(post);
        
        return post;
    }

    processFanoutQueue() {
        const events = this.queue.pollAll();
        let count = 0;

        events.forEach(post => {
            const author = this.db.getUser(post.authorId);
            if (!author) return;

            const isCeleb = author.isCelebrity || author.followers.size >= this.celebrityThreshold;
            if (!isCeleb) {
                // Push to all followers
                author.followers.forEach(followerId => {
                    this.cache.addToFeedCache(followerId, post.postId);
                    count++;
                });
            }
        });
        return count;
    }

    getNewsFeed(userId) {
        const logs = [];
        logs.push(`Initiating read path query for User: <b>${this.db.getUser(userId).username}</b>`);

        // 1. Get cached posts list (Push Model)
        const cachedIds = this.cache.getFeedCache(userId);
        logs.push(`Step 1: Fetching Feed Cache list from Redis. Found <b>${cachedIds.length}</b> cached post IDs.`);

        const regularPosts = [];
        cachedIds.forEach(pid => {
            const { post, hit } = this.cache.getCachedPost(pid);
            if (hit) {
                logs.push(` - Cache HIT for Post: <b>${pid}</b>`);
                regularPosts.push(post);
            } else {
                logs.push(` - Cache MISS for Post: <b>${pid}</b>. Fetching from Cassandra DB.`);
                const dbPost = this.db.getPost(pid);
                if (dbPost) {
                    this.cache.cachePost(dbPost);
                    regularPosts.push(dbPost);
                }
            }
        });

        // 2. Pull from followed celebrities (Pull Model)
        const celebrityPosts = [];
        const user = this.db.getUser(userId);
        
        user.following.forEach(followingId => {
            const following = this.db.getUser(followingId);
            const isCeleb = following.isCelebrity || following.followers.size >= this.celebrityThreshold;
            if (isCeleb) {
                logs.push(`Step 2: Followed user <b>${following.username}</b> is a celebrity. Pulling from Cassandra timeline...`);
                const timeline = this.db.getUserPosts(followingId, 10);
                logs.push(` - Fetched <b>${timeline.length}</b> posts from Celebrity timeline.`);
                celebrityPosts.push(...timeline);
            }
        });

        // 3. Merge & Sort
        logs.push(`Step 3: Merging regular feed cache and celebrity timelines...`);
        const allPosts = [...regularPosts, ...celebrityPosts];
        // Deduplicate
        const uniqueMap = {};
        allPosts.forEach(p => { uniqueMap[p.postId] = p; });
        const merged = Object.values(uniqueMap).sort((a, b) => b.timestamp - a.timestamp);
        logs.push(`Step 4: Chronological sort completed. Returning <b>${merged.length}</b> posts.`);

        return { feed: merged, logs: logs };
    }
}

// ----------------------------------------------------
// UI Logic & View Binding
// ----------------------------------------------------

const engine = new NewsFeedEngine();
let postCounter = 0;

// Initialize Demo Data
function initDemoData() {
    // Regular users
    engine.registerUser("U1", "Alice");
    engine.registerUser("U2", "Bob");
    engine.registerUser("U3", "Eve");
    
    // Celebrity users
    engine.registerUser("U4", "TaylorSwift", true);
    engine.registerUser("U5", "ElonMusk", true);

    // Initial relationships
    engine.followUser("U1", "U2"); // Alice follows Bob
    engine.followUser("U1", "U4"); // Alice follows TaylorSwift
    engine.followUser("U2", "U5"); // Bob follows ElonMusk
    engine.followUser("U3", "U1"); // Eve follows Alice
    engine.followUser("U3", "U5"); // Eve follows ElonMusk

    // Initial posts
    engine.createPost("U2", "P_INIT_1", "Bob: Hey everyone! Just starting out here.");
    engine.createPost("U4", "P_INIT_2", "TaylorSwift: Rehearsals for the tour are going great! 🎤✨");
    engine.createPost("U5", "P_INIT_3", "ElonMusk: Mars colonization is critical for humanity. 🚀");
    engine.createPost("U1", "P_INIT_4", "Alice: Coding some cool HLD projects today!");

    // Run first fanout
    engine.processFanoutQueue();
}

// DOM Elements
const usersListEl = document.getElementById("users-list");
const postAuthorSelect = document.getElementById("post-author");
const feedViewerSelect = document.getElementById("feed-viewer");
const postForm = document.getElementById("post-form");
const postContentEl = document.getElementById("post-content");
const kafkaCountEl = document.getElementById("kafka-count");
const kafkaQueueVisual = document.getElementById("kafka-queue-visual");
const btnProcessFanout = document.getElementById("btn-process-fanout");
const redisCachesEl = document.getElementById("redis-caches");
const executionLogsEl = document.getElementById("execution-logs");
const newsFeedEl = document.getElementById("news-feed");
const statHitsEl = document.getElementById("stat-hits");
const statMissesEl = document.getElementById("stat-misses");

const navItems = document.querySelectorAll(".nav-item");
const pageSections = document.querySelectorAll(".page-section");
const pageTitle = document.getElementById("page-title");
const pageSubtitle = document.getElementById("page-subtitle");

// Navigation Handler
navItems.forEach(item => {
    item.addEventListener("click", () => {
        const target = item.getAttribute("data-target");
        
        navItems.forEach(nav => nav.classList.remove("active"));
        pageSections.forEach(section => section.classList.remove("active"));
        
        item.classList.add("active");
        document.getElementById(`page-${target}`).classList.add("active");

        // Update titles
        if (target === "simulator") {
            pageTitle.innerText = "Simulator Dashboard";
            pageSubtitle.innerText = "Interactive visualizer of Hybrid Fanout & Cache-aside patterns";
        } else if (target === "architecture") {
            pageTitle.innerText = "System Architecture";
            pageSubtitle.innerText = "High-Level Architecture & Component Responsibilities";
        } else if (target === "schemas") {
            pageTitle.innerText = "Database & API Design";
            pageSubtitle.innerText = "Cassandra, PostgreSQL and RESTful API structures";
        } else if (target === "document") {
            pageTitle.innerText = "Technical HLD Document";
            pageSubtitle.innerText = "Full HLD requirements, Trade-offs and Architectural analysis";
            renderMarkdownDocs();
        }
    });
});

// Render Users List
function renderUsers() {
    usersListEl.innerHTML = "";
    Object.values(engine.db.users).forEach(user => {
        const isCeleb = user.isCelebrity || user.followers.size >= engine.celebrityThreshold;
        const div = document.createElement("div");
        div.className = `user-item ${isCeleb ? 'celebrity' : ''}`;
        
        // Build following list visual text
        const followingNames = Array.from(user.following).map(fid => engine.db.getUser(fid).username).join(", ") || "None";
        
        div.innerHTML = `
            <div class="user-info">
                <div class="user-avatar">${user.username.substring(0, 2).toUpperCase()}</div>
                <div class="user-details">
                    <span class="user-name">${user.username} ${isCeleb ? '👑' : ''}</span>
                    <span class="user-role">${user.followers.size} followers • Following: ${user.following.size}</span>
                </div>
            </div>
            <div style="font-size: 11px; max-width: 120px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--text-dark);" title="Following: ${followingNames}">
                Following: ${followingNames}
            </div>
        `;
        usersListEl.appendChild(div);
    });
}

// Render Select Dropdowns
function renderSelects() {
    const currentAuthor = postAuthorSelect.value;
    const currentViewer = feedViewerSelect.value;
    
    postAuthorSelect.innerHTML = "";
    feedViewerSelect.innerHTML = "";
    
    Object.values(engine.db.users).forEach(user => {
        const option1 = document.createElement("option");
        option1.value = user.userId;
        option1.innerText = user.username + (user.isCelebrity ? " 👑" : "");
        postAuthorSelect.appendChild(option1);

        const option2 = document.createElement("option");
        option2.value = user.userId;
        option2.innerText = user.username;
        feedViewerSelect.appendChild(option2);
    });

    if (currentAuthor) postAuthorSelect.value = currentAuthor;
    if (currentViewer) feedViewerSelect.value = currentViewer;
}

// Render Kafka Visualizer
function renderKafka() {
    const queue = engine.queue.queue;
    kafkaCountEl.innerText = queue.length;
    
    if (queue.length === 0) {
        kafkaQueueVisual.innerHTML = '<span class="queue-empty-msg">Queue is empty</span>';
        return;
    }
    
    kafkaQueueVisual.innerHTML = "";
    queue.forEach(post => {
        const div = document.createElement("div");
        div.className = "queue-item";
        div.innerText = `Post:${post.postId} (${post.authorName})`;
        kafkaQueueVisual.appendChild(div);
    });
}

// Render Redis Feed Caches
function renderRedis() {
    redisCachesEl.innerHTML = "";
    Object.entries(engine.cache.feedCaches).forEach(([userId, postIds]) => {
        const username = engine.db.getUser(userId).username;
        const row = document.createElement("div");
        row.className = "cache-row";
        
        let elementsHtml = postIds.map(pid => `<span class="cache-element">${pid}</span>`).join("");
        if (postIds.length === 0) {
            elementsHtml = '<span style="color: var(--text-dark); font-size: 11px;">Cache list empty</span>';
        }
        
        row.innerHTML = `
            <div class="cache-row-header">
                <span>user:feed:${username}</span>
                <span>Length: ${postIds.length}</span>
            </div>
            <div class="cache-elements">
                ${elementsHtml}
            </div>
        `;
        redisCachesEl.appendChild(row);
    });
}

// Render News Feed and Logs
function updateFeedView() {
    const viewerId = feedViewerSelect.value;
    if (!viewerId) return;

    const { feed, logs } = engine.getNewsFeed(viewerId);
    
    // Update stats
    statHitsEl.innerText = engine.cache.hits;
    statMissesEl.innerText = engine.cache.misses;

    // Render Logs
    executionLogsEl.innerHTML = "";
    logs.forEach(log => {
        const div = document.createElement("createElement" === "" ? "div" : "div");
        div.className = "log-entry";
        if (log.includes("Cache HIT")) div.className += " cache-hit";
        else if (log.includes("Cache MISS")) div.className += " cache-miss";
        else if (log.includes("Celebrity")) div.className += " fanout";
        else if (log.includes("Initiating")) div.className += " system";
        
        div.innerHTML = log;
        executionLogsEl.appendChild(div);
    });
    executionLogsEl.scrollTop = executionLogsEl.scrollHeight;

    // Render Feed
    newsFeedEl.innerHTML = "";
    if (feed.length === 0) {
        newsFeedEl.innerHTML = '<div class="empty-feed-msg">No posts in feed. Follow users or create posts to see content.</div>';
        return;
    }

    feed.forEach(post => {
        const card = document.createElement("div");
        card.className = `post-card ${post.isCelebrity ? 'celebrity-post' : ''}`;
        
        const dateStr = new Date(post.timestamp).toLocaleTimeString();
        
        card.innerHTML = `
            <div class="post-header">
                <div class="post-author-avatar">${post.authorName.substring(0, 2).toUpperCase()}</div>
                <div class="post-meta">
                    <span class="post-author">${post.authorName} ${post.isCelebrity ? '👑' : ''}</span>
                    <span class="post-time">${dateStr} • ID: ${post.postId}</span>
                </div>
            </div>
            <div class="post-content">${post.content}</div>
        `;
        newsFeedEl.appendChild(card);
    });
}

// Form Handlers & Button Listeners
postForm.addEventListener("submit", (e) => {
    e.preventDefault();
    const authorId = postAuthorSelect.value;
    const content = postContentEl.value;
    if (!authorId || !content) return;

    postCounter++;
    const postId = `P_${postCounter.toString().padStart(3, '0')}`;
    
    engine.createPost(authorId, postId, content);
    postContentEl.value = "";
    
    // Update views
    renderKafka();
    updateFeedView();
});

btnProcessFanout.addEventListener("click", () => {
    const count = engine.processFanoutQueue();
    
    // Add temporary visual log
    const div = document.createElement("div");
    div.className = "log-entry fanout";
    div.innerHTML = `⚙️ Asynchronous Fanout Workers processed Kafka events: <b>${count}</b> Feed Cache updates completed.`;
    executionLogsEl.appendChild(div);
    executionLogsEl.scrollTop = executionLogsEl.scrollHeight;

    renderKafka();
    renderRedis();
    updateFeedView();
});

feedViewerSelect.addEventListener("change", updateFeedView);

// Parse and render README.md into HTML
function renderMarkdownDocs() {
    const container = document.getElementById("markdown-doc-renderer");
    container.innerHTML = "<p>Loading documentation...</p>";

    fetch("README.md")
        .then(response => response.text())
        .then(text => {
            container.innerHTML = parseMarkdown(text);
        })
        .catch(err => {
            container.innerHTML = `<p style="color: var(--danger)">Error loading README.md: ${err.message}</p>`;
        });
}

// A simple Markdown parser to convert markdown text to HTML
function parseMarkdown(md) {
    let html = md;
    
    // Blockquotes/Alerts
    html = html.replace(/^> \[!NOTE\]\s*(.*)$/gm, '<div class="alert alert-note">$1</div>');
    
    // Code blocks
    html = html.replace(/```mermaid([\s\S]*?)```/g, '<div class="mermaid-block"><pre><code>$1</code></pre></div>');
    html = html.replace(/```sql([\s\S]*?)```/g, '<pre><code class="language-sql">$1</code></pre>');
    html = html.replace(/```cql([\s\S]*?)```/g, '<pre><code class="language-cql">$1</code></pre>');
    html = html.replace(/```json([\s\S]*?)```/g, '<pre><code class="language-json">$1</code></pre>');
    html = html.replace(/```text([\s\S]*?)```/g, '<pre><code>$1</code></pre>');
    html = html.replace(/`([^`]+)`/g, '<code>$1</code>');

    // Headings
    html = html.replace(/^# (.*)$/gm, '<h1>$1</h1>');
    html = html.replace(/^## (.*)$/gm, '<h2>$1</h2>');
    html = html.replace(/^### (.*)$/gm, '<h3>$1</h3>');

    // Tables
    html = html.replace(/\|(.+)\|/g, (match, p1) => {
        const cells = p1.split('|').map(c => c.trim());
        const isHeaderRow = cells.every(c => c.startsWith('---'));
        if (isHeaderRow) return '';
        
        const cellTag = match.includes('Aspect') ? 'th' : 'td';
        return `<tr>${cells.map(c => `<${cellTag}>${c}</${cellTag}>`).join('')}</tr>`;
    });
    // Wrap consecutive <tr>s in tables
    html = html.replace(/(<tr>[\s\S]*?<\/tr>)+/g, '<table>$&</table>');
    
    // Inline bold, lists, links
    html = html.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
    html = html.replace(/^\*\s*(.*)$/gm, '<li>$1</li>');
    html = html.replace(/(<li>[\s\S]*?<\/li>)+/g, '<ul>$&</ul>');
    html = html.replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2" target="_blank">$1</a>');

    return html;
}

// App Startup
window.addEventListener("DOMContentLoaded", () => {
    initDemoData();
    renderUsers();
    renderSelects();
    renderKafka();
    renderRedis();
    updateFeedView();
});
