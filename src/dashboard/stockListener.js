const CHANNELS = {
  lastSeen: process.env.ROBLOX_LAST_SEEN_CHANNEL_ID,
  stock: process.env.ROBLOX_STOCK_CHANNEL_ID,
  events: process.env.ROBLOX_EVENTS_CHANNEL_ID,
};

const MAX_MESSAGES = 100;

const feed = {
  lastSeen: [],
  stock: [],
  events: [],
};

const subscribers = new Set();

let initialized = false;

function getChannelKey(channelId) {
  return Object.keys(CHANNELS).find(
    (key) => CHANNELS[key] && CHANNELS[key] === channelId
  );
}

function formatMessage(message, channelKey) {
  return {
    id: message.id,
    channelId: message.channelId,
    category: channelKey,
    content: message.content || "",
    author: message.author
      ? {
          id: message.author.id,
          username: message.author.username,
          bot: message.author.bot,
        }
      : null,
    createdAt: message.createdAt?.toISOString() || new Date().toISOString(),
    editedAt: message.editedAt?.toISOString() || null,
    embeds: (message.embeds || []).map((embed) => ({
      title: embed.title || "",
      description: embed.description || "",
      url: embed.url || null,
      color: embed.color || null,
      timestamp: embed.timestamp || null,
      author: embed.author
        ? {
            name: embed.author.name || "",
            iconURL: embed.author.iconURL || null,
          }
        : null,
      footer: embed.footer
        ? { text: embed.footer.text || "" }
        : null,
      fields: (embed.fields || []).map((field) => ({
        name: field.name,
        value: field.value,
        inline: field.inline,
      })),
      image: embed.image?.url || null,
      thumbnail: embed.thumbnail?.url || null,
    })),
    attachments: [...(message.attachments?.values() || [])].map(
      (attachment) => ({
        name: attachment.name,
        url: attachment.url,
        contentType: attachment.contentType,
      })
    ),
  };
}

function publish(type, data) {
  const payload = JSON.stringify({ type, data });

  for (const subscriber of subscribers) {
    if (subscriber.destroyed || subscriber.writableEnded) {
      subscribers.delete(subscriber);
      continue;
    }

    try {
      subscriber.write(`event: update\ndata: ${payload}\n\n`);
    } catch {
      subscribers.delete(subscriber);
    }
  }
}

function saveMessage(message, channelKey) {
  const formatted = formatMessage(message, channelKey);
  const messages = feed[channelKey];

  const existingIndex = messages.findIndex(
    (item) => item.id === formatted.id
  );

  if (existingIndex !== -1) {
    messages.splice(existingIndex, 1);
  }

  messages.push(formatted);

  messages.sort(
    (a, b) => new Date(b.createdAt) - new Date(a.createdAt)
  );

  if (messages.length > MAX_MESSAGES) {
    messages.length = MAX_MESSAGES;
  }

  publish(channelKey, formatted);
}

export function getStockSnapshot() {
  return {
    lastSeen: [...feed.lastSeen],
    stock: [...feed.stock],
    events: [...feed.events],
  };
}

export function addStockSubscriber(response) {
  response.setHeader("Content-Type", "text/event-stream");
  response.setHeader("Cache-Control", "no-cache, no-transform");
  response.setHeader("Connection", "keep-alive");
  response.flushHeaders?.();

  subscribers.add(response);

  response.write(
    `event: snapshot\ndata: ${JSON.stringify(getStockSnapshot())}\n\n`
  );

  const heartbeat = setInterval(() => {
    if (!response.destroyed && !response.writableEnded) {
      response.write(": keep-alive\n\n");
    }
  }, 25000);

  response.on("close", () => {
    clearInterval(heartbeat);
    subscribers.delete(response);
  });
}

export async function initializeStockListener(client, logger = console) {
  if (initialized) return;
  initialized = true;

  const configuredChannels = Object.entries(CHANNELS).filter(
    ([, id]) => id
  );

  if (configuredChannels.length === 0) {
    logger.warn("[Stock Dashboard] No Discord channel IDs configured.");
    return;
  }

  logger.info("[Stock Dashboard] Starting Discord channel listener.");

  client.on("messageCreate", (message) => {
    const channelKey = getChannelKey(message.channelId);
    if (!channelKey) return;

    saveMessage(message, channelKey);

    logger.info(
      `[Stock Dashboard] New ${channelKey} message received.`
    );
  });

  client.on("messageUpdate", async (oldMessage, newMessage) => {
    const channelKey = getChannelKey(newMessage.channelId);
    if (!channelKey) return;

    try {
      const message = newMessage.partial
        ? await newMessage.fetch()
        : newMessage;

      saveMessage(message, channelKey);

      logger.info(
        `[Stock Dashboard] Updated ${channelKey} message received.`
      );
    } catch (error) {
      logger.error("[Stock Dashboard] Could not read edited message:", error);
    }
  });

  // Load recent messages so the dashboard is not empty on startup.
  for (const [channelKey, channelId] of configuredChannels) {
    try {
      const channel = await client.channels.fetch(channelId);

      if (!channel || !channel.messages) {
        logger.warn(
          `[Stock Dashboard] Cannot read channel ${channelId}.`
        );
        continue;
      }

      const messages = await channel.messages.fetch({ limit: 50 });

      for (const message of [...messages.values()].reverse()) {
        saveMessage(message, channelKey);
      }

      logger.info(
        `[Stock Dashboard] Loaded ${messages.size} messages from ${channelKey}.`
      );
    } catch (error) {
      logger.error(
        `[Stock Dashboard] Failed to load ${channelKey} history:`,
        error
      );
    }
  }

  logger.info("[Stock Dashboard] Listener is ready.");
}
