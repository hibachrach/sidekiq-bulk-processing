# frozen_string_literal: true

require "timecop"
require "sidekiq/bulk_processing/client"

RSpec.describe Sidekiq::BulkProcessing::Client, :with_test_redis do
  subject(:client) { described_class.new }

  let(:queue) { "my_queue" }
  let(:jid) { "abc123" }

  example "enqueue adds the elements to the queue (returning the set size), dequeue yields the items with their timestamps" do
    t1 = Time.now
    payload1 = {"foo" => "bar"}
    payload2 = {"baz" => "biz"}
    payload3 = {"tilly" => "cat"}
    payload4 = {"bilbo" => "bubbins"}
    size1 = Timecop.freeze(t1) do
      client.enqueue(queue:, payloads: [payload1, payload2])
    end
    size2 = Timecop.freeze(t1 + 10) do
      client.enqueue(queue:, payloads: [payload3])
    end
    size3 = Timecop.freeze(t1 + 15) do
      client.enqueue(queue:, payloads: [payload4])
    end

    expect(size1).to eq(2)
    expect(size2).to eq(3)
    expect(size3).to eq(4)

    client.dequeue(queue:, jid:) do |returned_payloads, timestamps|
      # Goes in chronological order, but when there's a tie, it falls back to
      # the lexical order
      expect(returned_payloads).to eq([payload2, payload1, payload3, payload4])
      times = [t1, t1, t1 + 10, t1 + 15]
      expected_timestamps = times.map { |t| t.to_datetime.strftime("%Q").to_f }
      expect(timestamps).to eq(expected_timestamps)
    end
  end

  describe "#enqueue" do
    it "is idempotent and deduplicating" do
      payload = {"foo" => "bar"}
      size1 = client.enqueue(queue:, payloads: [payload])
      size2 = client.enqueue(queue:, payloads: [payload, payload])

      expect(size1).to eq(1)
      expect(size2).to eq(1)
    end
  end

  describe "#dequeue" do
    it "can recover if interrupted for same jid" do
      payload1 = {"foo" => "bar"}
      payload2 = {"baz" => "biz"}
      payload3 = {"tilly" => "cat"}

      client.enqueue(queue:, payloads: [payload1, payload2])

      dequeued_vals = nil
      custom_error = Class.new(StandardError)
      expect do
        client.dequeue(queue:, jid:) do |payloads|
          dequeued_vals = payloads
          raise custom_error, "something that interrupts the dequeue process"
        end
      end.to raise_error(custom_error)

      expect(dequeued_vals).to contain_exactly(payload1, payload2)
      size = client.enqueue(queue:, payloads: [payload3])
      expect(size).to eq(1)
      retry_dequeued_vals = nil
      client.dequeue(queue:, jid:) do |payloads|
        retry_dequeued_vals = payloads
      end
      expect(retry_dequeued_vals).to contain_exactly(payload1, payload2)
    end

    it "yields empty lists and error when the queue does not exist" do
      block_yielded = false
      client.dequeue(queue: "does_not_exist", jid:) do |payloads, timestamps|
        block_yielded = true
        expect(payloads).to eq([])
        expect(timestamps).to eq([])
      end
      expect(block_yielded).to be(true)
    end
  end

  describe "#clear" do
    it 'clears the queue' do
      payload = {"foo" => "bar"}
      client.enqueue(queue:, payloads: [payload])

      expect { client.clear(queue:) }.to(change { client.depth(queue:) }.from(1).to(0))
    end
  end

  describe "#latency" do
    it "returns the milliseconds since the oldest queue entry was enqueued" do
      t1 = Time.now
      payload1 = {"foo" => "bar"}
      payload2 = {"baz" => "biz"}
      payload3 = {"tilly" => "cat"}
      payload4 = {"bilbo" => "bubbins"}
      Timecop.freeze(t1) do
        client.enqueue(queue:, payloads: [payload1, payload2])
      end
      Timecop.freeze(t1 + 10) do
        client.enqueue(queue:, payloads: [payload3])
      end
      Timecop.freeze(t1 + 15) do
        client.enqueue(queue:, payloads: [payload4])
      end
      Timecop.freeze(t1 + 20) do
        expect(client.latency(queue:)).to eq(20 * 1000)
      end
    end
  end

  describe "#depth" do
    it "returns the number of items in the queue" do
      payloads = [
        {"foo" => "bar"},
        {"baz" => "biz"},
        {"tilly" => "cat"},
        {"bilbo" => "bubbins"}
      ]
      client.enqueue(queue:, payloads:)
      expect(client.depth(queue:)).to eq(4)
    end
  end
end
