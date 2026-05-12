# Socialmedia_App
A Node.js–based social media intelligence pipeline that collects, enriches, and normalizes engagement data (comments, posts, and stats) from multiple platforms into a unified MongoDB database. The system automates the monitoring of brand presence across the social ecosystem, transforming raw API responses into analytics-ready datasets.

Features
Multi-platform social aggregation: Support for Facebook, Instagram, BlueSky, Threads, YouTube, and Reddit.
Queue-based architecture: AWS SQS integration for asynchronous task processing.
Automated engagement tracking: Collects comments, like counts, and post metadata.
MongoDB-based storage: Upsert logic to ensure data persistence without duplicates.
Real-time health monitoring: Integrated incident reporting via the Nexus API.
Smart Rate Limiting: Cooling delays and visibility timeout extensions for heavy scraping jobs.
Historical Data Range: Smart logic to fetch 7-day or 90-day windows for platforms like YouTube.
Profile Analytics: Tracks follower counts and channel statistics alongside content.

Sources Included
YouTube: Channel-wide comment scraping and subscriber stats.
BlueSky: Keyword search and profile actor feeds via AT Protocol.
Reddit: Subreddit monitoring and keyword-based post fetching.
Threads: User thread content and media metadata.
Facebook: Post and comment extraction via Graph API.
Instagram: Media metrics and comment threading.

Pipeline Flow
Task Received (SQS) ↓

Platform Authentication (Tokens/Login)
↓
Data Extraction (Posts, Comments, Stats)
↓
Normalization (Standardizing Unique IDs)
↓
Persistence (MongoDB Upsert)
↓
Logging & Incidents (AppLogs & Nexus)

Tech Stack
Node.js: Core runtime.
MongoDB: Data and log storage.
AWS SDK: SQS message management.
Axios / Node-Fetch: API communication.
Atproto/API: BlueSky integration.

Run
Install packages:
npm install

Run the scraper:
node facebookComments.js

Features of the Execution Engine
Long Polling: Continuously waits for new tasks from SQS.
Visibility Management: Automatically extends SQS visibility to prevent job overlapping.
Bulk Write Operations: High-performance MongoDB updates using ordered: false.
Centralized Logging: Captures scraper results and target counts in a dedicated log database.

Use Cases
Brand Reputation Management: Monitoring sentiment across all social channels.
Competitor Intelligence: Tracking engagement levels on rival social profiles.
Customer Support Aggregation: Identifying feedback across diverse platforms.
Market Research: Analyzing keyword trends on BlueSky and Reddit.
Creator Analytics: Automated tracking of YouTube and Instagram growth.
