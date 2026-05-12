import logger from './loggerConfig.js';
import { MongoClient, ServerApiVersion } from "mongodb";
import dotenv from 'dotenv';
import axios from 'axios';
import fs from 'fs';
import path from 'path';
import { promisify } from 'util';
import { fetchRedditPosts } from './RedditPosts.js';
import { fetchRedditPostsByKeyword } from './fetchRedditPostsByKeyword.js';
import { AtpAgent } from "@atproto/api";
import fetch from "node-fetch";
//const config = require('./config/config.json');
const config = JSON.parse(
  fs.readFileSync(path.resolve('./config/config.json'), 'utf8')
);
//import config from "./config/config.json" assert { type: "json" };
import AWS from "aws-sdk";
dotenv.config();

let visibilityTimeoutExtender;
// Load environment variables
const { EMAIL, PASSWORD, ACCESS_TOKEN: fbAccessToken, API_URL: fbApiUrl, FIELDS: fbFields } = config.facebookConfig;
const { ACCESS_TOKEN: igAccessToken, API_URL: igApiUrl, FIELDS: igFields } = config.instagramConfig;
const { ACCESS_TOKEN: threadAccessToken, USERID: threadUserId } = config.threadConfig;
const { API_KEY } = config.youtubeConfig;

const awsConfig = config.awsConfig;
const mongoConfig = config.mongoConfig;
const mongoLogConfig = config.mongoConfig;
const nexusConfig = config.nexusConfig;

AWS.config.update({
  accessKeyId: awsConfig.ACCESS_KEY_ID,
  secretAccessKey: awsConfig.SECRET_ACCESS_KEY,
  region: awsConfig.AWS_REGION,
});

const sqs = new AWS.SQS();
const queueUrl = awsConfig.SQS_QUEUE_URL;

let incidents = [];
let specialLogs = [];
// const getConfig = () => {
//   try {
//     const configData = fs.readFileSync('input.json');
//     return JSON.parse(configData);
//   } catch (error) {
//     console.error('Error reading config file:', error);
//     logger.info('Error reading config file:', error);
//     return {};
//   }
// };

const client = new MongoClient(mongoConfig.MONGO_URI, {
  useNewUrlParser: true,
  serverApi: {
    version: ServerApiVersion.v1,
    strict: true,
    deprecationErrors: true,
  },
});

const logClient = new MongoClient(mongoLogConfig?.MONGO_URI_LOGS, {
  useNewUrlParser: true,
  serverApi: {
    version: ServerApiVersion.v1,
    strict: true,
    deprecationErrors: true,
  },
});

//const { accessToken, date } = getConfig(); // Include date from input.json

let isRunning = false;

const login = async (token) => {
  try {
    // Perform login
    const loginResponse = await axios.post(
      'https://www.facebook.com/login/device-based/regular/login/',
      `email=${EMAIL}&pass=${PASSWORD}&default_persistent=0`,
      {
        withCredentials: true,
        validateStatus: status => status < 500 // Resolve only if the status code is less than 500
      }
    );

    // Check if login was successful
    if (loginResponse.status === 200 && loginResponse.data.includes('c_user')) {
      console.log(`Login successful for token: ${token}`);
      logger.info(`Login successful for token: ${token}`);
      return { status: true };
    } else {
      console.log(`Login failed for token: ${token}. Please check your credentials.`);
      logger.info(`Login failed for token: ${token}. Please check your credentials.`);
      return { status: false };
    }
  } catch (error) {
    console.error(`Error occurred during login for token: ${token}`, error);
    logger.info(`Error occurred during login for token: ${token}`, error);
    return { status: false };
  }
};

const getAllPosts = async (token) => {
  try {
    const postsResponse = await axios.get(fbApiUrl, {
      params: {
        access_token: token,
        fields: fbFields,
        limit: 2 // Limit number of posts
      }
    });

    // Extract post data
    const posts = postsResponse.data.data;
    return { status: true, data: posts };
  } catch (error) {
    console.error(`Error occurred while fetching posts for token: ${token}`, error);
    logger.info(`Error occurred while fetching posts for token: ${token}`, error);
    return { status: false };
  }
};

const getPostComments = async (postId, token) => {
  try {
    // Make request to get comments on the post
    const commentsResponse = await axios.get(
      `https://graph.facebook.com/${postId}/comments`,
      {
        params: {
          access_token: token
        }
      }
    );

    // Extract comments data and filter by fromDate
    const comments = commentsResponse.data.data.filter(comment => new Date(comment.created_time) >= new Date(date));
    return { status: true, data: comments };
  } catch (error) {
    console.error(`Error occurred while fetching comments for post ID: ${postId} and token: ${token}`, error);
    logger.info(`Error occurred while fetching comments for post ID: ${postId} and token: ${token}`, error);
    return { status: false };
  }
};


// Function to get media data from Instagram API
async function getMediaData(instagramHandle) {
  try {
    const response = await axios.get(igApiUrl, {
      params: {
        fields: igFields,
        access_token: igAccessToken
      }
    });
    return { status: true, data: response.data.data };
  } catch (error) {
    console.error('Error fetching data from API:');
    logger.info('Error fetching data from API:');
    return { status: false }
  }
}

const sleep = promisify(setTimeout);

const fetchFBComments = async (checkobj, typeFreq) => {
  var status = true
  const customers = [];
  const data = [];
  const token = fbAccessToken;
  const isLoggedIn = await login(token);
  let obj = {
    id: checkobj.details.checkId, accId: checkobj.checkId, url: checkobj.details.url, typeFreq: 'FB#720', count: 0,
    message: '', status: true, scraper_type: 'social_FB', ts: new Date().toISOString()
  };


  if (isLoggedIn.status) {
    const posts = await getAllPosts(token);

    if (posts.status) {

      for (const post of posts?.data) {
        const postId = post.id;
        const postDescription = post.message || post.story || ''; // Checking for both message and story
        const postUrl = post.permalink_url || ''; // Facebook post URL
        const postCreatedDate = post.created_time || '';
        const rescomments = await getPostComments(postId, token);

        const postData = {
          postId,
          postDescription,
          postUrl,
          postCreatedDate,
          comments: []
        };

        if (rescomments.status) {
          for (const comment of rescomments.data) {
            const commentId = comment.id;
            const commentCreatorName = comment.from ? comment.from.name || '' : ''; //comment.from.name || '';
            const commentCreatedDate = comment.created_time || '';
            const commentDescription = comment.message || '';

            const commentData = {
              commentId,
              commentCreatorName,
              commentCreatedDate,
              commentDescription
            };

            postData.comments.push(commentData);

          }

          obj.count = postData.comments?.length;
          obj.status = true;
          obj.message = `${postData.comments?.length} comments recieved`;
        }
        postData[`name`] = `customer${checkobj.id}`;
        postData[`ID`] = checkobj.accId;
        postData[`accountId`] = checkobj.accId;
        postData[`checkId`] = checkobj.details.checkId;
        postData[`uniqueId`] = `${checkobj.details.checkId}${checkobj.accId}${postId}`;
        if (checkobj.details.checkId?.indexOf('companyId:') > -1) {
          postData['companyId'] = checkobj.details.checkId?.replace('companyId:', '')
        }
        postData[`date`] = new Date().toISOString();
        postData['postPageUrl'] = checkobj?.details?.url;
        data.push(postData);
      }

      /* const customer = {};
      customer[`name`] = `customer${checkobj.id}`;
      customer[`ID`] = checkobj.accId;
      customer[`accountId`] = checkobj.accId;
      customer[`checkId`] = checkobj.details.checkId;
      if (checkobj.details.checkId?.indexOf('companyId:') > -1) {
        customer['companyId'] = checkobj.details.checkId?.replace('companyId:', '')
      }
      customer[`postData`] = data;
      customer[`date`] = new Date().toISOString(); */
      //customers.push(data);
      incidents.push({
        status: 'PASS',
        details: '',
        reason: '',
        checkId: checkobj.details?.checkId,
        accountId: checkobj?.accId,
        when: new Date().toISOString()
      });
    } else {
      console.log(`No posts found for the user with token: ${token}`);
      logger.info(`No posts found for the user with token: ${token}`);
      incidents.push({
        status: 'FAIL',
        details: 'No posts found',
        reason: 'No posts found',
        checkId: checkobj.details?.checkId,
        accountId: checkobj?.accId,
        when: new Date().toISOString()
      });
      obj.status = true;
      obj.message = `0 comments found`;
    }
  } else {
    console.log(`Unable to proceed without login for token: ${token}`);
    logger.info(`Unable to proceed without login for token: ${token}`);
    incidents.push({
      status: 'FAIL',
      details: 'AuthToken is not valid/expired',
      reason: 'AuthToken is not valid/expired',
      checkId: checkobj.details?.checkId,
      accountId: checkobj?.accId,
      when: new Date().toISOString()
    });
    obj.status = false;
    obj.message = `AuthToken is not valid/expired`;
  }


  // Write data to JSON file
  fs.writeFileSync('output_data.json', JSON.stringify({ data }, null, 2));
  console.log('Data saved to output_data.json');
  logger.info('Data saved to output_data.json');



  // Call insertToMongo after saving data to file
  await insertToMongo(data, 'FBComments', typeFreq, checkobj);

  specialLogs.push(obj);

  return true;
};

const fetchInstaComments = async (checkobj, typeFreq) => {
  const customers = [];
  const instagramHandle = checkobj.details.instagramHandle;
  const res = await getMediaData(instagramHandle);
  let obj = {
    id: checkobj.details.checkId, accId: checkobj.checkId, url: checkobj.details.instagramHandle, typeFreq: 'INSTAGRAM#720', count: 0,
    message: '', status: true, scraper_type: 'social_INSTAGRAM', ts: new Date().toISOString()
  };
  if (res.status && res?.data?.length > 0) {
    const data = [];
    for (const media of res.data) {
      const mediaData = {
        mediaId: media.id,
        postId: media.id,
        caption: media.caption || '',
        permalink: media.permalink || '',
        likeCount: media.like_count || 0,
        comments: media.comments || []
      };

      mediaData[`ID`] = checkobj.accId;
      mediaData[`accountId`] = checkobj.accId;
      mediaData[`checkId`] = checkobj.details.checkId;
      mediaData[`postPageUrl`] = checkobj.details.url;
      if (checkobj.details.checkId.indexOf('companyId') > -1) {
        mediaData[`companyId`] = checkobj.details.checkId?.replace('companyId:', '');
      }
      mediaData[`checkCategory`] = checkobj.checkCategory;
      mediaData[`frequency`] = checkobj.details.frequency;
      mediaData[`typeFreq`] = checkobj.typeFreq;
      mediaData[`date`] = new Date().toISOString();
      mediaData[`uniqueId`] = `${checkobj.details.checkId}${checkobj.accId}${media.id}`;
      data.push(mediaData);

    }
    const customer = {};
    obj['message'] = `${data?.length} insta record fetched`;
    obj['count'] = data?.length;


    obj['status'] = true;

    customers.push(...data);
    incidents.push({
      status: 'PASS',
      details: '',
      reason: '',
      checkId: checkobj.details?.checkId,
      accountId: checkobj?.accId,
      when: new Date().toISOString()
    });

  } else {
    console.log(`No media found for the user with Instagram handle: ${instagramHandle}`);
    logger.info(`No media found for the user with Instagram handle: ${instagramHandle}`);
    incidents.push({
      status: 'FAIL',
      details: 'No data fetch',
      reason: 'No data fetch',
      checkId: checkobj.details?.checkId,
      accountId: checkobj?.accId,
      when: new Date().toISOString()
    });
    obj['message'] = `0 insta record fetched`;
    obj['count'] = data?.length;


    obj['status'] = true;
  }

  specialLogs.push(obj);

  // Write data to JSON file
  fs.writeFileSync('output_data.json', JSON.stringify({ customers }, null, 2));
  console.log('Data saved to output_data.json', customers);
  logger.info('Data saved to output_data.json');

  // Call insertToMongo after saving data to file
  await insertToMongo(customers, 'InstaComments', typeFreq, checkobj);
  return true;
};

const insertRedditPostToMongo = async (data, collectionName) => {
  try {
    console.log('insertRedditPostToMongo: Ready to connect', JSON.stringify(data));
    await client.connect();
    console.log('insertRedditPostToMongo: Connection established');

    const dbParams = {
      ordered: false,
    };

    const bulkOps = data.map((record) => {
      // Determine source: 'keyword' if explicitly set or URL contains 'phrase'
      let source = '';

      if (record.keyword || (record.url && record.url.includes('/phrase/'))) {
        source = 'keyword';
      } else if (record.url) {
        source = 'url';
      }

      return {
        updateOne: {
          filter: { uniqueDocKey: record.uniqueDocKey },
          update: {
            $set: {
              ...record,
              source, // keyword or url
              fetchedAt: new Date().toISOString(),
            },
          },
          upsert: true,
        },
      };
    });

    await client
      .db('collect')
      .collection(collectionName)
      .bulkWrite(bulkOps, dbParams);

    console.log('✅ Successfully wrote to MongoDB');
    logger.info('✅ Successfully wrote to MongoDB');
  } catch (err) {
    console.error('❌ Error writing to MongoDB:', err);
    logger.error('❌ Error writing to MongoDB:', err);
  } finally {
    await client.close();
  }
};



const fetchBlueSkyPosts = async (checkobj, keywords, profileHandle) => {
  console.log('checkobj-=-=', checkobj);

  const limit = 10;
  const results = [];

  try {
    const agent = new AtpAgent({ service: "https://bsky.social" });
    await agent.login({
      identifier: 'did:plc:tuz2yyettcbdfx24i6wqxuqr',
      password: 'Creatorpriya@15', // Secure this in production
    });

    // Fetch posts by keywords
    if (keywords?.length > 0) {
      for (const keyword of keywords) {
        console.log(`Searching posts for keyword: ${keyword}`);
        const postsData = await agent.app.bsky.feed.searchPosts({
          q: keyword,
          limit,
        });
        results.push({ keyword, data: postsData.data.posts });
      }
    }

    // Fetch posts by profile handle
    if (profileHandle) {
      console.log(`Fetching posts for profile: ${profileHandle}`);

      const profileData = await agent.api.app.bsky.actor.getProfile({
        actor: profileHandle,
      });

      if (!profileData?.data?.did) {
        throw new Error(`Unable to resolve DID for profile: ${profileHandle}`);
      }

      const did = profileData.data.did;
      console.log(`Resolved profile handle ${profileHandle} to DID: ${did}`);

      // 📊 Save BlueSky Stats to Mongo
      const stats = profileData.data;
      const blueskyStats = {
        followers: stats.followersCount || 0,
        following: stats.followsCount || 0,
        posts: stats.postsCount || 0,
        displayName: stats.displayName || '',
        description: stats.description || '',
        avatar: stats.avatar || '',
        companyId: checkobj?.checkId?.replace('COMPANY:', ''),
        url: checkobj?.url,
        profileHandle: profileHandle,
        date: new Date().toISOString(),
        uniqueId: `${profileHandle}_${checkobj?.checkId?.replace('COMPANY:', '')}`
      };

      console.log('📊 BlueSky Stats:', blueskyStats);
      await insertBlueskyToMongo([blueskyStats], 'bluesky_stats', true); // true for isStats

      // Fetch posts
      const profilePostsData = await agent.api.app.bsky.feed.getAuthorFeed({
        actor: did,
        limit,
      });

      results.push({
        profileHandle,
        data: profilePostsData.data.feed,
      });
    }

    fs.writeFileSync('bluesky_results.json', JSON.stringify(results, null, 2), 'utf-8');
    console.log('BlueSky data saved to bluesky_results.json');

    // Prepare data for MongoDB
    let blueskyPosts = [];
    results.forEach((element) => {
      if (element.keyword) {
        const posts = element.data.map((item) => ({
          ...item,
          title: item?.record?.embed?.external?.title || '',
          description: item?.record?.embed?.external?.description || item?.record?.text || '',
          thumb: item?.record?.embed?.external?.thumb || '',
          author: item?.author,
          uri: item?.uri || '',
          date: new Date().toISOString(),
          keyword: element.keyword,
          url: checkobj?.url,
          companyId: checkobj?.checkId?.replace('COMPANY:', ''),
        }));
        blueskyPosts.push(...posts);
      } else if (element.profileHandle) {
        const posts = element.data.map((item) => ({
          ...item,
          title: item?.post?.record?.embed?.external?.title || '',
          description: item?.post?.record?.embed?.external?.description || '',
          thumb: item?.post?.record?.embed?.external?.thumb || '',
          author: item?.post?.author,
          uri: item?.post?.uri || '',
          date: new Date().toISOString(),
          profileHandle: element.profileHandle,
          url: checkobj?.url,
          companyId: checkobj?.checkId?.replace('COMPANY:', ''),
        }));
        blueskyPosts.push(...posts);
      }
    });

    console.log('blueskyPosts-=-=', blueskyPosts);
    fs.writeFileSync('bluesky_final_results.json', JSON.stringify(blueskyPosts, null, 2), 'utf-8');

    // Insert posts into Mongo
    //await insertBlueskyToMongo(blueskyPosts, 'bluesky_posts');

    return blueskyPosts;
  } catch (error) {
    console.error('Error fetching BlueSky posts:', error);
    logger.error('Error fetching BlueSky posts:', error);
    return [];
  }
};


// ========== TEST CODE (at the bottom of the same file) ==========

// const test = async () => {
//   // const checkobj = {
//   //   url: 'https://example.com',
//   //   checkId: 'COMPANY:123456',
//   // };

//   const keywords = ['love', 'boss']; // example keywords
//   const profileHandle = 'kumail.bsky.social'; // example profile handle (must exist on BlueSky)

//   const results = await fetchBlueSkyPosts(keywords, profileHandle);
//   console.log('Final Results:', results);
// };

const insertBlueskyToMongo = async (data, collectionName, isStats = false) => {
  if (!Array.isArray(data) || data.length === 0) return;

  try {
    await client.connect();
    const dbParams = { ordered: false };

    const bulkOps = data.map((record) => ({
      updateOne: {
        filter: isStats
          ? { uniqueId: record.uniqueId }
          : { uri: record.uri },
        update: {
          $set: { ...record },
        },
        upsert: true,
      },
    }));

    await client
      .db('collect')
      .collection(collectionName)
      .bulkWrite(bulkOps, dbParams);

    console.log('successfully wrote to mongo');
    logger.info('Successfully wrote to mongo');
    //await insertSpecialLogtoMongo({ targetMessage:`${data.length} record fetched for ${data[0].url}`, messageId:'', url: data[0].url  }, 'BLUESKY#720', data[0]?.companyId, '');

  } catch (err) {
    console.error('Error writing to mongo:', err);
    logger.error('Error writing to mongo:', err);
  } finally {
    await client.close();
  }
};

const SEVEN_DAYS_AGO = new Date(Date.now() - 7 * 24 * 60 * 60 * 1000);
const NINETY_DAYS_AGO = new Date(Date.now() - 90 * 24 * 60 * 60 * 1000);

const fetchYouTubeComments = async (checkobj, CHANNEL_URL, client) => {
  const allComments = [];
  const failedVideos = [];

  function delay(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  function extractHandleFromUrl(url) {
    const match = url.match(/\/@[\w.-]+/);
    return match ? match[0] : null;
  }

  // ---------------------------
  // 1) RESOLVE CHANNEL ID
  // ---------------------------
  async function resolveChannelId(channelHandle) {
    try {
      const url = "https://www.googleapis.com/youtube/v3/search";
      const params = {
        part: "snippet",
        q: channelHandle,
        type: "channel",
        key: API_KEY,
        maxResults: 1,
      };

      const response = await axios.get(url, { params });
      const channel = response.data.items?.[0];
      return channel?.snippet?.channelId || null;
    } catch (err) {
      console.error("❌ resolveChannelId API error:", err.response?.data || err.message);
      return null;
    }
  }

  // ---------------------------
  // 2) CHECK IF 90-DAY COMMENTS ALREADY SAVED
  // ---------------------------
  async function has90DayComments(channelUrl) {
    try {
      const existing = await client
        .db("collect")
        .collection("youtube_comments")
        .findOne({ channelUrl });
      return !!existing;
    } catch (err) {
      console.error(`❌ DB lookup error for ${channelUrl}: ${err.message}`);
      return false;
    }
  }

  // ---------------------------
  // 3) SAVE YOUTUBE STATS
  // ---------------------------
  async function saveYouTubeStats(channelId, checkObj) {
    try {
      const url = "https://www.googleapis.com/youtube/v3/channels";
      const params = {
        part: "statistics",
        id: channelId,
        key: API_KEY,
      };

      const res = await axios.get(url, { params });
      const stats = res.data.items?.[0]?.statistics;

      if (!stats) return;

      const youtubeStats = {
        channel_id: channelId,
        companyId: checkObj?.details?.checkId?.replace("companyId:", ""),
        url: checkObj?.details?.url,
        video_count: parseInt(stats.videoCount, 10),
        subscriber_count: parseInt(stats.subscriberCount, 10),
        date: new Date().toISOString(),
        uniqueId: `${channelId}_${checkObj?.details?.checkId?.replace("companyId:", "")}`,
      };

      await insertThreadsToMongo([youtubeStats], "youtube_stats", checkobj);

    } catch (err) {
      console.error("❌ saveYouTubeStats API error:", err.response?.data || err.message);
    }
  }

  // ---------------------------
  // 4) GET ALL VIDEOS IN UPLOADS PLAYLIST
  // ---------------------------
  async function getAllVideos(channelId) {
    try {

      // Step A: get upload playlist ID
      const res = await axios.get("https://www.googleapis.com/youtube/v3/channels", {
        params: {
          part: "contentDetails",
          id: channelId,
          key: API_KEY,
        }
      });

      const uploadsPlaylistId =
        res.data.items?.[0]?.contentDetails?.relatedPlaylists?.uploads;

      if (!uploadsPlaylistId) throw new Error("Uploads playlist not found.");

      const allVideos = [];
      let nextPageToken = null;

      // Step B: fetch playlist videos
      while (true) {
        try {
          const playlistParams = {
            part: "snippet",
            playlistId: uploadsPlaylistId,
            maxResults: 50,
            key: API_KEY,
            ...(nextPageToken && { pageToken: nextPageToken }),
          };

          const playlistRes = await axios.get(
            "https://www.googleapis.com/youtube/v3/playlistItems",
            { params: playlistParams }
          );

          const items = playlistRes.data.items || [];

          for (const item of items) {
            const snippet = item.snippet;
            allVideos.push({
              videoId: snippet.resourceId.videoId,
              title: snippet.title,
              publishedAt: snippet.publishedAt,
            });
          }

          nextPageToken = playlistRes.data.nextPageToken;
          if (!nextPageToken) break;

        } catch (err) {
          console.error(
            "❌ playlistItems API error:",
            err.response?.data || err.message
          );
          break;
        }
      }

      return allVideos;

    } catch (err) {
      console.error("❌ getAllVideos API error:", err.response?.data || err.message);
      return [];
    }
  }

  // ---------------------------
  // 5) GET COMMENTS FOR A VIDEO
  // ---------------------------
  async function getRecentCommentsForVideo(videoId, rangeStart) {
    try {
      let comments = [];
      let nextPageToken = null;
      let keepFetching = true;

      while (keepFetching) {
        try {
          const res = await axios.get(
            "https://www.googleapis.com/youtube/v3/commentThreads",
            {
              params: {
                part: "snippet",
                videoId,
                maxResults: 100,
                order: "time",
                textFormat: "plainText",
                key: API_KEY,
                ...(nextPageToken && { pageToken: nextPageToken }),
              },
            }
          );

          for (const item of res.data.items || []) {
            const snippet = item.snippet.topLevelComment.snippet;
            const publishedAt = new Date(snippet.publishedAt);

            if (publishedAt >= rangeStart) {
              comments.push({
                videoId,
                videoUrl: `https://www.youtube.com/watch?v=${videoId}`,
                author: snippet.authorDisplayName,
                commentId: item.snippet.topLevelComment.id,
                text: snippet.textDisplay,
                publishedAt: snippet.publishedAt,
                likeCount: snippet.likeCount,
              });
            } else {
              keepFetching = false;
              break;
            }
          }

          nextPageToken = res.data.nextPageToken;
          if (!nextPageToken || !keepFetching) break;

        } catch (err) {
          throw err; // handled by safeFetchComments
        }
      }

      return comments;

    } catch (err) {
      console.error(
        `❌ getRecentCommentsForVideo error (${videoId}):`,
        err.response?.data || err.message
      );
      throw err;
    }
  }

  // ---------------------------
  // 6) SAFE WRAPPER WITH RETRIES
  // ---------------------------
  async function safeFetchComments(videoId, rangeStart, retries = 3, delayMs = 1000) {
    for (let attempt = 1; attempt <= retries; attempt++) {
      try {
        return await getRecentCommentsForVideo(videoId, rangeStart);
      } catch (err) {
        const status = err.response?.status;
        const reason = err.response?.data?.error?.errors?.[0]?.reason;
        const message = err.response?.data?.error?.message || err.message;

        if (status === 403 || status === 429) {
          if (reason === "commentsDisabled") {
            console.warn(`🚫 Comments disabled for video ${videoId}`);
            return [];
          }

          if (reason === "quotaExceeded" || reason === "dailyLimitExceeded") {
            console.error(`❌ QUOTA EXCEEDED for video ${videoId}`);
            return [];
          }

          console.warn(
            `⚠️ Rate limit on ${videoId}. Retrying ${attempt}/${retries}...`
          );
          await delay(delayMs * attempt);

        } else {
          console.error(`❌ Error fetching comments on ${videoId}:`, message);
          return [];
        }
      }
    }

    console.error(`❌ Max retries exceeded for video ${videoId}`);
    return [];
  }

  // ---------------------------
  // MAIN EXECUTION
  // ---------------------------
  try {
    const handle = extractHandleFromUrl(CHANNEL_URL);
    if (!handle) throw new Error("Invalid YouTube handle");

    const channelId = await resolveChannelId(handle);
    if (!channelId) throw new Error("Could not resolve channel ID");

    const isAlreadyFetched = await has90DayComments(CHANNEL_URL);

    const rangeType = isAlreadyFetched ? "7days" : "90days";
    const rangeStart = isAlreadyFetched ? SEVEN_DAYS_AGO : NINETY_DAYS_AGO;

    const videos = await getAllVideos(channelId);
    console.log(`🎞️ Total videos found: ${videos.length}`);

    for (const video of videos) {
      const comments = await safeFetchComments(video.videoId, rangeStart);

      if (comments.length === 0) {
        failedVideos.push(video.videoId);
        continue;
      }

      const enriched = comments.map(c => ({
        ...c,
        channelUrl: CHANNEL_URL,
        title: video.title,
        companyId: checkobj?.details?.checkId?.replace("companyId:", ""),
        url: checkobj?.details?.url,
        date: new Date().toISOString(),
        uniqueId: `${checkobj?.details?.checkId?.replace("COMPANY:", "")}_${checkobj?.details?.url}_${c.commentId}`,
        range: rangeType,
      }));

      allComments.push(...enriched);

      await delay(500);
    }

    await insertThreadsToMongo(allComments, "youtube_comments", checkobj);
    await saveYouTubeStats(channelId, checkobj);

    if (failedVideos.length > 0) {
      console.warn(`⚠️ ${failedVideos.length} videos failed. IDs:`, failedVideos);
    }

    return allComments;

  } catch (err) {
    console.error("❌ Script error:", err.response?.data || err.message);
    return [];
  }
};


const fetchThreadsPosts = async (checkobj, threadsUrl, accessToken) => {
  console.log("Fetching Threads data...", accessToken);
  const results = [];
  try {
    const userId = threadUserId;// await fetchUserIdFromAccessToken(accessToken);
    if (!userId) throw new Error("Could not retrieve user ID.");

    const postsData = await fetchThreadsUserPosts(userId, accessToken);
    if (!postsData) throw new Error("No posts found.");

    // Process and structure data
    const threadsPosts = postsData.data.map((post) => ({
      id: post.id,
      postId: post.id,
      mediaType: post.media_type,
      mediaUrl: post.media_url || post.thumbnail_url || "",
      text: post.text || "",
      permalink: post.permalink || "",
      timestamp: post.timestamp || "",
      username: post.username || "",
      url: checkobj?.details?.url,
      companyId: checkobj?.details?.checkId?.replace("COMPANY:", ""),
      uniqueId: `${checkobj?.details?.checkId}${checkobj?.accId}${post.id}`
    }));

    results.push(...threadsPosts);

    fs.writeFileSync("threads_results.json", JSON.stringify(results, null, 2), "utf-8");
    console.log("Threads data saved to threads_results.json");

    await insertThreadsToMongo(threadsPosts, "threads", checkobj);

    return threadsPosts;
  } catch (error) {
    console.error("Error fetching Threads posts:", error);
  }
};

const fetchUserIdFromAccessToken = async (accessToken) => {
  try {
    const url = `https://graph.threads.net/v1.0/me?fields=id&access_token=${accessToken}`;
    const response = await fetch(url);
    if (!response.ok) throw new Error(`Error fetching user ID: ${response.statusText}`);
    const data = await response.json();
    return data.id;
  } catch (error) {
    console.error("Error fetching user ID:", error);
    return null;
  }
};

const fetchThreadsUserPosts = async (userId, accessToken) => {
  try {
    const url = `https://graph.threads.net/v1.0/${userId}/threads?fields=id,media_type,media_url,permalink,username,text,timestamp`;
    const response = await fetch(url, { headers: { Authorization: `Bearer ${accessToken}` } });
    if (!response.ok) throw new Error(`Error fetching posts: ${response.statusText}`);
    return await response.json();
  } catch (error) {
    console.error("Error fetching user posts:", error);
    return null;
  }
};

const insertThreadsToMongo = async (data, collectionName, iterator) => {
  try {
    await client.connect();
    const bulkOps = data.map((record) => ({
      updateOne: {
        filter: { uniqueId: record.uniqueId },
        update: { $set: { ...record } },
        upsert: true,
      },
    }));

    await client.db("collect").collection(collectionName).bulkWrite(bulkOps, { ordered: false });
    console.log("Successfully wrote Threads data to MongoDB");

  } catch (err) {
    console.error("Error writing to MongoDB:", err);
  } finally {
    await client.close();
  }
};

const insertToMongo = async (customers, collectionName, typeFreq, iterator) => {
  try {
    await client.connect();
    const dbParams = {
      ordered: false,
    };

    const bulkOps = customers.map((record) => ({
      updateOne: {
        filter: { uniqueId: record.uniqueId },
        update: {
          $set: { ...record },
        },
        upsert: true,
      },
    }));

    await client
      .db('collect')
      .collection(collectionName)
      .bulkWrite(bulkOps, dbParams);

    console.log('successfully wrote to mongo');
    logger.info('Successfully wrote to mongo');
    await insertSpecialLogtoMongo({ targetMessage: `${customers?.length} record fetched for ${iterator.details.url}`, messageId: '', scraperResult: [{ 'url': iterator.details.url, 'count': customers.length, 'id': iterator.details?.checkId }] }, typeFreq, iterator.details?.checkId, iterator?.accId);
  } catch (err) {
    console.error('Error writing to mongo:', err);
    logger.error('Error writing to mongo:', err);
  } finally {
    await client.close();
  }
};

const insertSpecialLogtoMongo = async (obj, typeFreq, checkId, accId) => {
  try {
    console.log('Insert special log');
    await client.connect();
    const specialLogData = {
      date: new Date().toISOString(),
      checkId: checkId,
      checkType: typeFreq,
      target: obj.targetMessage,
      messageId: obj.MessageId,
      accId: accId // Add account ID
      // ID: ID,

    };
    if (Object.keys(obj).indexOf('scraperResult') > -1) {
      specialLogData['scraperResult'] = obj.scraperResult;
    }
    await logClient.connect();
    await logClient
      .db("applogs")
      .collection("fb_sqs_logs")
      .insertOne(specialLogData);

    console.log("Log count inserted.");
  } catch (error) {
    console.error(`Special log record insertion failed: ${error}`);
  } finally {
    await logClient.close();
  }
};

// Function to delete processed message from SQS
async function deleteProcessedMessageFromSQS(message) {
  console.log('Deleting message ReceiptHandle = ', message.ReceiptHandle);
  logger.info('Deleting message ReceiptHandle = ', message.ReceiptHandle);
  const deleteParams = {
    QueueUrl: queueUrl,
    ReceiptHandle: message.ReceiptHandle,
  };

  try {
    await sqs.deleteMessage(deleteParams).promise();
    console.log("Deleted processed message from SQS.");
    logger.info("Deleted processed message from SQS.");
  } catch (error) {
    console.error("Error deleting message from SQS:", error);
    logger.info("Error deleting message from SQS:", error);
  }
}

function extendVisibilityTimeout(receiptHandle) {
  return setInterval(async () => {
    try {
      console.log('Extending visibility timeout...');
      logger.info('Extending visibility timeout...');
      await sqs.changeMessageVisibility({
        QueueUrl: queueUrl,
        ReceiptHandle: receiptHandle,
        VisibilityTimeout: 240 // Extend visibility by 4 minutes
      }).promise();
    } catch (error) {
      logger.info('Error extending visibility timeout:', error);
      console.error('Error extending visibility timeout:', error);
    }
  }, 120000); // Extend every 2 minutes (120000 milliseconds)
}

async function insertAppLogs() {
  try {

    await logClient.connect();
    let queryresp = await logClient
      .db("applogs")
      .collection("scraper_url_log")
      .insertMany(specialLogs);


    console.log(queryresp);
    specialLogs = [];
  } catch (error) {
    console.error('error==', error);
  } finally {
    logClient.close();
  }
}

const receiveAndProcessMessages = async () => {
  const params = {
    QueueUrl: queueUrl,
    MaxNumberOfMessages: 1,
    VisibilityTimeout: 240, // Time to process the message (in seconds)
    WaitTimeSeconds: 10, // Long polling (wait for messages)
  };

  try {
    //const { Messages } = await sqs.receiveMessage(params).promise(); // receive messages from SQS
    let Messages = [{
      MessageId: 'bdd8598a-88b1-4de5-9747-21c56c65b703',
      ReceiptHandle: 'AQEBCFO975hRywCyqNwDWhlXVJuNTocQ7jTrPePb6C9EpyNNRcYtIghsV1VFBjM6MGUs/eQX14jMtl1rF7a55zZBLcDANRwC2vgCB3avd1/b/9Zz7HPVSo/dDm6qShxKATalvrOCvz4RAfvscsuvVaHSeinMN3akfIMr3I0SnGCUAzpIvwlp1FKicvsqJWRm+MLFHl46QXIyQqaziwrHkCqFAnz8sinSS1dy6ZA+rTIQGs3U2MSFuoCqKqsQbKIDoDupPxZWR3ehSZWDcGpoMX8zDg==',
      MD5OfBody: '8a19ce2e3ed894cec7538bece8d958f5',
      Body: '[{"accId":"64af81ee1df9ff14dfeb8021","checkCategory":"REPUTATION","details":{"checkId":"68ae8e6a1fc39640c493f82e","frequency":720,"url":"https://bsky.app/profile/augmentcode.com"},"id":"68ae8e6a1fc39640c493f82e","typeFreq":"BLUESKY#720"}]'
    }]; 
    /* let Messages = [{
      MessageId: '826785c5-c8d3-4bdb-807b-94a26fb6a3f1',
      ReceiptHandle: 'AQEBo6HQdX0Hqn1VRrwXV2q4BOlx+5ZbPddWJd0MCv+hsaA1wrA0cMKJibU5ZHIp5+MCxcQExPBNxH6IUSs+DZhU91vS33KmD4894N8qRJuZZ0wmHpr6IklWGXwbN2t+X2ry/jM2spNXLM4jzHR6Fc/uDHf+kIDFZQjK8B2GLkgNgUtP8qjNmvWmbiFDHkXRbMgUR8TPfkcWaJZFZ8smwqVCD7KRCRMYPxDrLpQWNRPhfMtfkxKBL9WELrkKrnanGXlE6GC0d6NQqJNj3YNComwiHA==',
      MD5OfBody: '310b68f2347cae3235f6d51428748db4',
      Body: '[{"accId":"63a3e9d81ad234f3215538e8","checkCategory":"THREADS","details":{"checkId":"companyId:678a7d5999f15a61f699474e","url":"https://www.threads.net/@priyaa__1522"},"id":"companyId:678a7d5999f15a61f699474e","typeFreq":"THREADS#720","checkType":"THREADS","source":"threads.com"}]'
    }]; */
    console.log('Messages-==-', Messages);
    if (Messages && Messages.length > 0) {
      console.log('Message recived');
      logger.info('Message recived');
      const message = Messages.shift();
      const bodyArray = JSON.parse(message.Body);

      if (bodyArray.length === 0) {
        isRunning = false;
        console.log('Empty Body Received!');
        logger.info('Empty Body Received!');
        return;
      }
      //await deleteProcessedMessageFromSQS(message);
      if (!Array.isArray(bodyArray)) {
        // await deleteProcessedMessageFromSQS(message);
        isRunning = false;
        return;
      }
      console.log(message);
      logger.info(message);

      let checkCount = bodyArray.length;
      let targetMessage = `${checkCount} checks read from SQS`;
      const typeFreq = bodyArray[0]?.typeFreq;;
      console.log(targetMessage);
      let checkId = "";
      if (checkCount == 1) {
        checkId = bodyArray[0].details.checkId;
      } else if (checkCount > 1) {
        checkId = bodyArray.map(obj => obj.details.checkId).join(',');
      }

      await insertSpecialLogtoMongo({ targetMessage, messageId: message.MessageId }, typeFreq, checkId, bodyArray[0].accId);
      //visibilityTimeoutExtender = extendVisibilityTimeout(message.ReceiptHandle);
      for (const iterator of bodyArray) {
        let msg = '';
          let status = 'PASS';
          if (typeFreq === 'REDDIT#720') {
              const { url, keyword: originalKeyword, checkId } = iterator.details || {};
              const { accId } = iterator;
            
              // Extract keyword from URL if it's a /phrase/{keyword} pattern
              let keyword = originalKeyword;
              if (!keyword && url && url.includes('/phrase/')) {
                const parts = url.split('/phrase/');
                if (parts.length > 1) {
                  keyword = decodeURIComponent(parts[1].split('/')[0]);
                }
              }
            
              if (!url && !keyword) {
                incidents.push({
                  status: 'FAIL',
                  details: 'URL or keyword is missing',
                  reason: 'URL or keyword is missing',
                  checkId,
                  accountId: accId,
                  when: new Date().toISOString()
                });
                return;
              }
            
              console.log('iterator-=-=-', iterator);
              let posts = [];
            
              // Fetch from subreddit URL (only if it's not a /phrase/ keyword URL)
              if (url && !url.includes('/phrase/')) {
                const urlPosts = await fetchRedditPosts(iterator, typeFreq);
                posts.push(...urlPosts.map(p => ({ ...p, url, "postPageUrl":url })));
              }
            
              // Fetch from keyword if explicitly provided or extracted from /phrase/
              if (keyword) {
                const keywordPosts = await fetchRedditPostsByKeyword(keyword, typeFreq);
                posts.push(...keywordPosts.map(p => ({ ...p, keyword, "postPageUrl":url })));
              }
            
              console.log('Data fetched-==-', posts.length);
            
              if (posts.length > 0) {
                incidents.push({
                  status: 'PASS',
                  details: '',
                  reason: '',
                  checkId,
                  accountId: accId,
                  when: new Date().toISOString()
                });
            
                await insertRedditPostToMongo(posts, 'RedditComments');
            
                await insertSpecialLogtoMongo({
                  targetMessage: `${posts.length} record${posts.length > 1 ? 's' : ''} fetched for ${url || keyword}`,
                  messageId: message.MessageId,
                  scraperResult: [{
                    url: url || keyword,
                    count: posts.length,
                    id: checkId
                  }]
                }, typeFreq, checkId, accId);
            
                specialLogs.push({
                  id: checkId,
                  accId,
                  url: url || keyword,
                  typeFreq,
                  count: posts.length,
                  message: `${posts.length} record${posts.length > 1 ? 's' : ''} fetched for ${url || keyword}`,
                  status: true,
                  scraper_type: 'social_REDDIT',
                  ts: new Date().toISOString()
                });
              } else {
                incidents.push({
                  status: 'FAIL',
                  details: 'No data found',
                  reason: 'No Reddit posts found for provided URL or keyword',
                  checkId,
                  accountId: accId,
                     when: new Date().toISOString()
                });
              }
            }
            else
            if (typeFreq === 'INSTAGRAM#720') {
              if (typeof iterator.details.instagramHandle !== 'undefined' && iterator.details.instagramHandle !== null && iterator.details.instagramHandle !== '') {
                await fetchInstaComments(iterator, typeFreq);
            } else {

              incidents.push({
                status: 'FAIL',
                details: 'Instagram handle is missing',
                reason: 'Instagram handle is missing',
                checkId: iterator.details?.checkId,
                accountId: iterator?.accId,
                when: new Date().toISOString()
              });
            }
          } else if (typeFreq === 'FB#720') {
            await fetchFBComments(iterator, typeFreq);

            /* if (typeof iterator.details.fbAuthToken !== 'undefined' && iterator.details.fbAuthToken !== null && iterator.details.fbAuthToken !== '') {
              await fetchFBComments(iterator, typeFreq);
            } else {

              incidents.push({
                status: 'FAIL',
                details: 'Token is missing',
                reason: 'Token is missing',
                checkId: iterator.details?.checkId,
                accountId: iterator?.accId,
                when: new Date().toISOString()
              });
            } */
          } else if (typeFreq === 'BLUESKY#720') {
            // Parse the URL
            const urlObj = new URL(iterator.details?.url);

            // Check if the URL contains "q" (for keywords)
            const keywords = urlObj.searchParams.get('q')?.split(',');

            // Check if the URL contains a profile handle
            let profileHandle = null;
            if (urlObj.pathname.startsWith('/profile/')) {
              profileHandle = urlObj.pathname.split('/profile/')[1];
            }

            // Call the fetchBlueSkyPosts method with both keywords and profileHandle
            if ((keywords && keywords.length > 0) || profileHandle) {
              let blueskyPosts = await fetchBlueSkyPosts(iterator.details, keywords, profileHandle);
              if (blueskyPosts?.length > 0) {
                await insertBlueskyToMongo(blueskyPosts, 'bluesky');
                await insertSpecialLogtoMongo({ targetMessage: `${blueskyPosts.length} record fetched for ${blueskyPosts[0].url}`, messageId: '', scraperResult: [{ 'url': blueskyPosts[0].url, 'count': blueskyPosts.length, 'id': blueskyPosts[0].companyId }] }, 'BLUESKY#720', blueskyPosts[0]?.companyId, '');

                let obj = {
                  id: iterator.details.checkId, accId: iterator.accId, url: iterator.details.url, typeFreq: 'BLUESKY#720', count: blueskyPosts.length,
                  message: `${blueskyPosts.length} record fetched for ${blueskyPosts[0].url}`, status: true, scraper_type: 'social_BLUESKY', ts: new Date().toISOString()
                };
                specialLogs.push(obj);
              } else {
                await insertSpecialLogtoMongo({ targetMessage: `0 record fetched for ${iterator.details.url}`, messageId: '', scraperResult: [{ 'url': iterator.details.url, 'count': 0, 'id': iterator.details.checkId }] }, 'BLUESKY#720', iterator.details.checkId, '');

                let obj = {
                  id: iterator.details.checkId, accId: iterator.accId, url: iterator.details.url, typeFreq: 'BLUESKY#720', count: 0,
                  message: `0 record fetched`, status: true, scraper_type: 'social_BLUESKY', ts: new Date().toISOString()
                };
                specialLogs.push(obj);
              }

            }
            else {
              incidents.push({
                status: 'FAIL',
                details: 'Keywords or User Handle are missing',
                reason: 'Keywords or User Handle are missing',
                checkId: iterator.details?.checkId,
                accountId: iterator?.accId,
                when: new Date().toISOString(),
              });
              let obj = {
                id: iterator.details.checkId, accId: iterator.accId, url: iterator.details.url, typeFreq: 'BLUESKY#720', count: 0,
                message: `Keywords or User Handle are missing`, status: false, scraper_type: 'social_BLUESKY', ts: new Date().toISOString()
              };
              specialLogs.push(obj);
            }
          } else if (typeFreq === 'THREADS#720') {
            if (threadAccessToken) {
              let data = await fetchThreadsPosts(iterator, iterator.details.url, threadAccessToken);
              await insertSpecialLogtoMongo({ targetMessage: `${data.length} record fetched for ${iterator.details.url}`, messageId: "", scraperResult: [{ 'url': iterator.details.url, 'count': data.length, 'id': iterator.details?.checkId }] }, "THREADS#720", iterator.details?.checkId, iterator?.accId);

              let obj = {
                id: iterator.details.checkId, accId: iterator.accId, url: iterator.details.url, typeFreq: 'THREADS#720', count: data?.length,
                message: `${data.length} record fetched for ${iterator.details.url}`, status: false, scraper_type: 'social_THREADS', ts: new Date().toISOString()
              };
              specialLogs.push(obj);
            } else {
              incidents.push({
                status: 'FAIL',
                details: 'Keywords or User Handle are missing',
                reason: 'Keywords or User Handle are missing',
                checkId: iterator.details?.checkId,
                accountId: iterator?.accId,
                when: new Date().toISOString(),
              });
              let obj = {
                id: iterator.details.checkId, accId: iterator.accId, url: iterator.details.url, typeFreq: 'THREADS#720', count: 0,
                message: `Token is missing or expired`, status: false, scraper_type: 'social_THREADS', ts: new Date().toISOString()
              };
              specialLogs.push(obj);
            }
          } else if (typeFreq === 'YOUTUBE#1440') {
            if (iterator.details.url) {
              let data = await fetchYouTubeComments(iterator, iterator.details.url, client);
              await insertSpecialLogtoMongo({ targetMessage: `${data.length} record fetched for ${iterator.details.url}`, messageId: "", scraperResult: [{ 'url': iterator.details.url, 'count': data.length, 'id': iterator.details?.checkId }] }, "YOUTUBE#1440", iterator.details?.checkId, iterator?.accId);
              let obj = {
                id: iterator.details.checkId, accId: iterator.accId, url: iterator.details.url, typeFreq: 'YOUTUBE#1440', count: data?.length,
                message: `${data.length} record fetched for ${iterator.details.url}`, status: false, scraper_type: 'social_YOUTUBE', ts: new Date().toISOString()
              };
              specialLogs.push(obj);
            } else {
              incidents.push({
                status: 'FAIL',
                details: 'URL is missing',
                reason: 'URL is missing',
                checkId: iterator.details?.checkId,
                accountId: iterator?.accId,
                when: new Date().toISOString(),
              });
              let obj = {
                id: iterator.details.checkId, accId: iterator.accId, url: iterator.details.url, typeFreq: 'YOUTUBE#1440', count: 0,
                message: `URL is missing`, status: false, scraper_type: 'social_YOUTUBE', ts: new Date().toISOString()
              };
              specialLogs.push(obj);
            }

          }
      }

      if (incidents.length > 0) {
        try {
          let nexusSession = await axios.post(`${nexusConfig.Host}/nexus/v1/login`, { "email": nexusConfig.USERNAME, "password": nexusConfig.PASSWORD }); //await getSession();
          // console.log('nexusSession-==-',nexusSession);
          let sessionid = nexusSession?.data?.data?.sessionId;

          let IncidentRes = await axios.post(`${nexusConfig.Host}/portend/v1/incidents`, incidents, { headers: { sessionId: sessionid } });
          console.log("Incident Response Data:", IncidentRes.data);
        } catch (error) {
          console.error('Error in inserting incident');
        }

      }

      if (specialLogs?.length > 0) {
        insertAppLogs();
      }

      // await deleteProcessedMessageFromSQS(message);
      clearTimeout(visibilityTimeoutExtender);
      isRunning = false;
    } else {
      isRunning = false;
      clearTimeout(visibilityTimeoutExtender);
      console.log('No messages found')
    }
  } catch (error) {
    clearTimeout(visibilityTimeoutExtender);
    console.error("Error receiving messages:", error);
  }
}

setInterval(async () => {
  if (!isRunning) {
    isRunning = true;
    await receiveAndProcessMessages();
    // isRunning = false;
  }
}, 5000);