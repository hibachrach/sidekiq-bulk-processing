# frozen_string_literal: true

require "date"
require "sidekiq"

module Sidekiq
  module BulkProcessing
    # Implementation of
    # https://www.mikeperham.com/2020/12/14/grouping-events-for-later-processing/
    class Client
      PREFIX = "sidekiq-bulk-processing"
      EXPIRY = 60 * 60 * 24 * 7 # 7 days

      def initialize(sidekiq_api = ::Sidekiq)
        @sidekiq_api = sidekiq_api
      end

      # @param queue [String] the name of the queue you're adding to
      # @param payloads [Array] JSON-serializable objects
      # @note the queue is a sorted set; adding a new item with the same JSON-serialized value will have no effect
      # Adds the (JSON-serialized) payload into the queue
      def enqueue(queue:, payloads:)
        serialized_payloads = payloads.map { |p| sidekiq_api.dump_json(p) }
        score = ms_timestamp
        args = serialized_payloads.map { |sp| [score, sp] }
        queue_key = queue_key(queue:)
        _, queue_depth = redis do |conn|
          conn.pipelined do |p|
            p.zadd(
              queue_key,
              "LT", # Only update the timestamp if it's Less Than (earlier) than what was already there
              *args
            )
            p.zcard(queue_key)
          end
        end
        queue_depth
      end

      # @param queue [String] the name of the queue you're pulling from
      # @param jid [String] the Sidekiq jid of the job taking ownership of the items in the queue
      # @yieldparam payloads [Array] all of the payloads currently in the queue (deserialized)
      # @yieldparam timestamps [Array<Float>] the times when the corresponding payload was enqueued (in milliseconds since epoch).
      # @return whatever the block returns
      # @note If the jid given has already dequeued from the given queue, those elements will be yielded again.
      # @note The jid specifies the owning job of the dequeued items so that it can working through them again if it retries.
      # Yields the full contents of the queue
      def dequeue(queue:, jid:, &blk)
        queue_key = queue_key(queue:)
        claim_key = [PREFIX, queue, jid].join(":")

        _, _, elements_with_timestamps =
          redis do |conn|
            conn.pipelined do |p|
              # Renames `queue_key` to `claim_key` unless `claim_key`  already exists
              p.renamenx(queue_key, claim_key)
              p.expire(claim_key, EXPIRY)
              # Fetch all elements from `claim_key` with scores (ms timestamps)
              p.zrange(claim_key, 0, -1, "WITHSCORES")
            end
          rescue RedisClient::CommandError => e
            raise unless e.message.include?("no such key")
            [nil, nil, []]
          end
        elements_with_timestamps.map! do |el, ms_timestamp|
          [sidekiq_api.load_json(el), ms_timestamp.to_f]
        end

        elements, timestamps = elements_with_timestamps.transpose

        results = blk.call(elements || [], timestamps || [])

        redis do |conn|
          conn.del(claim_key)
        end
        results
      end

      # @param queue [String] the name of the queue you're clearing
      def clear(queue:)
        redis do |conn|
          conn.del(queue_key(queue:))
        end
      end

      # @param queue [String] the name of the queue you're checking
      # @return [Float] the age of the oldest element in the queue in milliseconds
      def latency(queue:)
        resp = redis do |conn|
          conn.zrange(queue_key(queue:), 0, 0, "WITHSCORES")
        end
        pair = resp.first
        oldest_ms_timestamp = pair.last
        ms_timestamp.to_f - oldest_ms_timestamp.to_f
      end

      # @param queue [String] The name of the queue you're checking
      # @return [Integer] the size of the queue
      def depth(queue:)
        redis do |conn|
          conn.zcard(queue_key(queue:))
        end
      end

      private

      def ms_timestamp
        DateTime.now.strftime("%Q")
      end

      def queue_key(queue:)
        [PREFIX, queue].join(":")
      end

      def redis(&blk)
        sidekiq_api.redis(&blk)
      end

      attr_reader :sidekiq_api
    end
  end
end
