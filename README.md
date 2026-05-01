# Sidekiq::Bulk::Processing

[![CI](https://github.com/hibachrach/sidekiq-bulk-processing/actions/workflows/main.yml/badge.svg)](https://github.com/hibachrach/sidekiq-bulk-processing/actions)

A [Sidekiq] extension that allows you to enqueue payloads individually but process them in bulk.

## Installation

TODO: Replace `UPDATE_WITH_YOUR_GEM_NAME_IMMEDIATELY_AFTER_RELEASE_TO_RUBYGEMS_ORG` with your gem name right after releasing it to RubyGems.org. Please do not do it earlier due to security reasons. Alternatively, replace this section with instructions to install your gem from git if you don't plan to release to RubyGems.org.

Install the gem and add to the application's Gemfile by executing:

```bash
bundle add UPDATE_WITH_YOUR_GEM_NAME_IMMEDIATELY_AFTER_RELEASE_TO_RUBYGEMS_ORG
```

If bundler is not being used to manage dependencies, install the gem by executing:

```bash
gem install UPDATE_WITH_YOUR_GEM_NAME_IMMEDIATELY_AFTER_RELEASE_TO_RUBYGEMS_ORG
```

## Usage

First create a client:

```ruby
client = Sidekiq::BulkProcessing::Client.new
```

Then, you can enqueue JSON-serializable payloads into a bulk processing queue:

```ruby
client.enqueue(queue: "my_queue", payloads: [{ "foo" => "bar" }, { "baz" => "biz"}])
```

> [!NOTE]
> The queue is implemented as a [Redis sorted set][redis_sorted_set], so adding
> an item already in the queue (or an item that is equal to one once serialized
> into JSON) will have no effect.

> [!WARNING]
> The `queue` parameter used with `Sidekiq::BulkProcessing` has _nothing_ to do with Sidekiq's queues. They are completely separate.

> [!TIP]
> The return value of `enqueue` is the number of items in the queue after your
> addition. You can use this to trigger a processing job once going beyond a
> threshold.

Then, in a Sidekiq job, you can dequeue the queue contents with `dequeue`:

```ruby
class MyBulkProcessingJob
  include Sidekiq::Job

  def perform
    ret_val = client.dequeue(queue: "my_queue", jid: jid) do |items|
      # ...
      :something # block return values are passed along
    end
    ret_val # => :something
  end
end
```

> [!WARNING]
> Make sure your job has retries enabled. Otherwise, items which are pulled
> from the queue will just be abandoned after being dequeued.

> [!WARNING]
> Like all Sidekiq jobs, make sure that the block passed to `dequeue` is
> idempotent. If the method gets interrupted and the job retries, the items
> will be iterated over again (from the start).

For metrics purposes, you can also accept a second block argument from
`dequeue` which has the Unix time in milliseconds of when each entry into
the queue was added:

```ruby
class MyJob
  include Sidekiq::Job

  def perform
    client.dequeue(queue: "my_queue", jid: jid) do |items, timestamps|
      items.zip(timestamps).each |item, timestamp|
        puts "#{item} was enqueued at #{Time.at(0, timestamp, :millisecond)}"
      end
    end
  end
end
```

To clear the entire queue, you can use the `clear` method:

```ruby
class MyJob
  include Sidekiq::Job

  def perform
    client.enqueue(queue: "my_queue", payloads: [{ "foo" => "bar" }])
    client.clear
    client.dequeue(queue: "my_queue", jid: jid) do |items|
      puts items.length # => 0
    end
  end
end
```

The client also provides `latency` and `depth` methods for tracking the status of a given queue.

```ruby
# Age, in milliseconds, of the oldest item in the queue
client.latency(queue: 'my_queue') # => 3730.2
# Size of the queue
client.depth(queue: 'my_queue') # => 4
```

## Development

After checking out the repo, run `bin/setup` to install dependencies. Then, run `rake spec` to run the tests. You can also run `bin/console` for an interactive prompt that will allow you to experiment.

To install this gem onto your local machine, run `bundle exec rake install`. To release a new version, update the version number in `version.rb`, and then run `bundle exec rake release`, which will create a git tag for the version, push git commits and the created tag, and push the `.gem` file to [rubygems.org](https://rubygems.org).

## Contributing

Bug reports and pull requests are welcome on GitHub at https://github.com/hibachrach/sidekiq-bulk-processing. This project is intended to be a safe, welcoming space for collaboration, and contributors are expected to adhere to the [code of conduct](https://github.com/hibachrach/sidekiq-bulk-processing/blob/main/CODE_OF_CONDUCT.md).

## License

The gem is available as open source under the terms of the [MIT License](https://opensource.org/licenses/MIT).

## Code of Conduct

Everyone interacting in the Sidekiq::Bulk::Processing project's codebases, issue trackers, chat rooms and mailing lists is expected to follow the [code of conduct](https://github.com/hibachrach/sidekiq-bulk-processing/blob/main/CODE_OF_CONDUCT.md).

## Prior art

This gem is effectively an implementation of ["Grouping Events for Later Processing"][mperham_grouping_events_for_later_processing].

[sidekiq]: https://sidekiq.org "Simple, efficient background jobs for Ruby."
[redis_sorted_set]: https://redis.io/docs/latest/develop/data-types/sorted-sets/
[mperham_grouping_events_for_later_processing]: https://www.mikeperham.com/2020/12/14/grouping-events-for-later-processing/
