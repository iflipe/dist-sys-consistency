# Messaging with eventual consistency and causal consistency

## Overview

The goal of this task is to implement two versions of a messages feed (twitter-like) where multiple servers can receive posts and share them with the others so they can provide the feed in a endpoint to people to view it.

The messages are like simplified tweets where there is only text but they can receive replies.

The first version implements the concept of eventual consistency. The main use case is that a reply can arrive at the feed even if the original message didn't yet.

The second version implements causal consistency where the inclusion of the consequences (replies) in the feed are conditioned by the reception of cause (original tweet).

## Logic regards

Each message consists of:

- `ID`: int,
- `server_id`: int,
- `author`: str,
- `content`: str,
- `timestamp`: int,
- `prev_message`: int (used to signal to which message the reply refers to)

The timestamp is based on lamport-clock for each server. Internally, the causality of a message is determined by the analysis of a vectorial logic-clock where each server keeps track of the others timestamps.

In order to see the discrepancies, a server has a one in three chance of delaying for 20s the asynchronous sharing of the received message with the others (while keeping the ability to forward later messages).

## Implementation

The task must be implemented in Python using fastAPI, uvicorn and tests must be written and ran to verify the use cases listed.
