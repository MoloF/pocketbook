// A fixture of the lint (lint/fixtures.ts): a page or the server of the site
// that reaches a store or a service other than BFF. Every import is refused.
import { Pool } from 'pg';
import { Kafka } from 'kafkajs';
import Redis from 'ioredis';
import { createClient } from 'redis';
import { credentials } from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { Client } from 'pg/lib/client';
import postgres from 'postgres';
import { createClient as redisClient } from '@redis/client';
import Rdkafka from 'node-rdkafka';
import { createConnectTransport } from '@connectrpc/connect-web';
import grpc from 'grpc';
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { Producer } from '@confluentinc/kafka-javascript/lib/producer';
import postgresCJS from 'postgres/cjs/src/index.js';
import { Client as RdClient } from 'node-rdkafka/lib/client';
import { Server } from 'grpc/src/server';

export const clients = [Pool, Kafka, Redis, createClient, credentials, loadSync, Client, postgres, redisClient, Rdkafka, createConnectTransport, grpc, KafkaJS, Producer, postgresCJS, RdClient, Server];
export const late = () => import('pg');
export const required = require('ioredis');
export const confluent = () => import('@confluentinc/kafka-javascript');
