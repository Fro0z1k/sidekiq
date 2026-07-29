# Sidekiq for Python

A Python port of [Sidekiq](https://github.com/mperham/sidekiq) — the popular Ruby background job processor. This library is **wire-compatible** with Ruby Sidekiq's Redis format, so you can enqueue jobs from Python and process them from Ruby (and vice versa).

## Installation

```bash
pip install -e .
```

## Quick Start

```python
from sidekiq import Sidekiq

app = Sidekiq(redis_url="redis://localhost:6379/0")

@app.worker(queue="default", retry=5)
def send_email(user_id, subject):
    print(f"Sending email to user #{user_id}: {subject}")

# Enqueue a job
send_email.perform_async(42, "Welcome!")

# Schedule for later (300 seconds from now)
send_email.perform_in(300, 42, "Reminder")
```

Run the worker process:

```bash
sidekiq-py -r myapp.workers -q default -c 10
```

---

## Ruby → Python Migration Guide

This section maps every major Sidekiq concept from Ruby to Python, side by side.

### Worker Definition

**Ruby:**
```ruby
class HardWorker
  include Sidekiq::Worker
  sidekiq_options queue: 'critical', retry: 5, backtrace: true

  def perform(name, count)
    puts "Doing #{name} #{count} times"
  end
end
```

**Python (function-based — recommended):**
```python
@app.worker(queue="critical", retry=5)
def hard_work(name, count):
    print(f"Doing {name} {count} times")
```

**Python (class-based — closer to Ruby style):**
```python
from sidekiq import Worker

@app.register
class HardWork(Worker):
    queue = "critical"
    retry_count = 5
    backtrace = True

    def perform(self, name, count):
        print(f"Doing {name} {count} times")
```

### Enqueuing Jobs

| Ruby | Python |
|------|--------|
| `HardWorker.perform_async("task", 5)` | `hard_work.perform_async("task", 5)` |
| `HardWorker.perform_in(5.minutes, "task", 5)` | `hard_work.perform_in(300, "task", 5)` |
| `HardWorker.perform_at(time, "task", 5)` | `hard_work.perform_at(timestamp, "task", 5)` |
| `Sidekiq::Client.push(...)` | `Client(app).push(...)` |
| `Sidekiq::Client.push_bulk(...)` | `Client(app).push_bulk(...)` |

### Configuration

**Ruby:**
```ruby
Sidekiq.configure_server do |config|
  config.redis = { url: 'redis://redis.example.com:6379/0', namespace: 'myapp' }
end

Sidekiq.configure_client do |config|
  config.redis = { url: 'redis://redis.example.com:6379/0', namespace: 'myapp' }
end
```

**Python:**
```python
app = Sidekiq(
    redis_url="redis://redis.example.com:6379/0",
    namespace="myapp",
    concurrency=15,
    queues=["default", "critical", "critical", "critical"],  # critical has weight 3
)
```

### Middleware

**Ruby (server middleware):**
```ruby
class MyMiddleware
  def call(worker, msg, queue)
    puts "Before job"
    yield
    puts "After job"
  end
end

Sidekiq.configure_server do |config|
  config.server_middleware do |chain|
    chain.add MyMiddleware
  end
end
```

**Python (server middleware):**
```python
from sidekiq.middleware.chain import ServerMiddleware

class MyMiddleware(ServerMiddleware):
    def call(self, worker, msg, queue, yield_fn):
        print("Before job")
        result = yield_fn(worker, msg, queue)
        print("After job")
        return result

app.server_middleware.add(MyMiddleware())
```

**Ruby (client middleware):**
```ruby
class MyClientMiddleware
  def call(worker_class, msg, queue, redis_pool)
    msg['custom_field'] = 'value'
    yield
  end
end
```

**Python (client middleware):**
```python
from sidekiq.middleware.chain import ClientMiddleware

class MyClientMiddleware(ClientMiddleware):
    def call(self, worker_class, msg, queue, yield_fn):
        msg["custom_field"] = "value"
        return yield_fn(worker_class, msg, queue)

app.client_middleware.add(MyClientMiddleware())
```

### Middleware Chain Operations

| Ruby | Python |
|------|--------|
| `chain.add MyMiddleware` | `chain.add(MyMiddleware())` |
| `chain.prepend MyMiddleware` | `chain.prepend(MyMiddleware())` |
| `chain.insert_before Other, Mine` | `chain.insert_before(Other, MyMiddleware())` |
| `chain.insert_after Other, Mine` | `chain.insert_after(Other, MyMiddleware())` |
| `chain.remove MyMiddleware` | `chain.remove(MyMiddleware)` |

### Testing

**Ruby:**
```ruby
require 'sidekiq/testing'

# Fake mode (default) — jobs stored in memory
Sidekiq::Testing.fake!
HardWorker.perform_async(1, 2)
HardWorker.jobs.size  # => 1
HardWorker.drain      # execute all jobs
HardWorker.clear      # discard all jobs

# Inline mode — jobs execute immediately
Sidekiq::Testing.inline!
HardWorker.perform_async(1, 2)  # runs immediately

# Disable — normal Redis behavior
Sidekiq::Testing.disable!
```

**Python:**
```python
from sidekiq.testing import TestMode

# Fake mode — jobs stored in memory
with TestMode.fake(app):
    hard_work.perform_async(1, 2)
    assert len(TestMode.jobs_for(hard_work)) == 1
    TestMode.drain(hard_work)    # execute all jobs
    TestMode.clear(hard_work)    # discard all jobs

# Inline mode — jobs execute immediately
with TestMode.inline(app):
    hard_work.perform_async(1, 2)  # runs immediately

# Outside context managers → normal Redis behavior
```

### API / Inspection

**Ruby:**
```ruby
stats = Sidekiq::Stats.new
stats.processed
stats.failed
stats.queues

queue = Sidekiq::Queue.new('default')
queue.size
queue.clear

Sidekiq::RetrySet.new.size
Sidekiq::ScheduledSet.new.size
Sidekiq::DeadSet.new.size
```

**Python:**
```python
from sidekiq.api import Stats, Queue, RetrySet, ScheduledSet, DeadSet

stats = Stats(app)
stats.processed
stats.failed
stats.queues

queue = Queue(app, "default")
queue.size
queue.clear()

RetrySet(app).size
ScheduledSet(app).size
DeadSet(app).size
```

### Lifecycle Hooks

**Ruby:**
```ruby
Sidekiq.on(:startup)  { puts "Starting up!" }
Sidekiq.on(:quiet)    { puts "Quieting..." }
Sidekiq.on(:shutdown) { puts "Shutting down!" }
```

**Python:**
```python
app.on("startup",  lambda: print("Starting up!"))
app.on("quiet",    lambda: print("Quieting..."))
app.on("shutdown", lambda: print("Shutting down!"))
```

### CLI

**Ruby:**
```bash
bundle exec sidekiq -r ./app.rb -q default,5 -q critical,10 -c 25
```

**Python:**
```bash
sidekiq-py -r myapp.workers -q default,5 -q critical,10 -c 25
```

| Ruby flag | Python flag | Description |
|-----------|-------------|-------------|
| `-r ./app.rb` | `-r myapp.workers` | Module/file to load |
| `-q name,weight` | `-q name,weight` | Queue with optional weight |
| `-c 25` | `-c 25` | Concurrency (threads) |
| `-e production` | `--redis-url ...` | Environment / Redis URL |
| `-t 8` | `-t 8` | Shutdown timeout |
| `-d` | *(not supported)* | Daemonize |
| `-L file` | *(use logging config)* | Log file |
| `-v` | `-v` | Verbose logging |

### Signals

| Signal | Ruby | Python |
|--------|------|--------|
| `SIGTERM` / `SIGINT` | Graceful shutdown | Graceful shutdown |
| `SIGUSR1` | Quiet (stop fetching) | Quiet (stop fetching) |

### Redis Data Structures (Shared Format)

Both Ruby and Python Sidekiq use identical Redis keys and data structures, enabling cross-language job processing:

| Key | Type | Description |
|-----|------|-------------|
| `queue:{name}` | LIST | Pending jobs |
| `queues` | SET | All queue names |
| `schedule` | SORTED SET | Future/scheduled jobs |
| `retry` | SORTED SET | Failed jobs awaiting retry |
| `dead` | SORTED SET | Jobs that exhausted retries |
| `stat:processed` | STRING | Global processed counter |
| `stat:failed` | STRING | Global failed counter |

### Job JSON Format (Identical)

```json
{
  "class": "myapp.workers.hard_work",
  "args": [1, 2, 3],
  "queue": "default",
  "retry": true,
  "jid": "abc123def456789012345678",
  "created_at": 1234567890.123,
  "enqueued_at": 1234567890.456
}
```

---

## Ruby ↔ Python Interoperability

To process Ruby Sidekiq jobs from Python, register handlers with the Ruby class name:

```python
app = Sidekiq(redis_url="redis://localhost:6379/0")

# This name matches Ruby's HardWorker class
app.register_worker("HardWorker", lambda name, count: print(f"{name} x{count}"))
```

To enqueue jobs from Python for Ruby workers:

```python
from sidekiq.client import Client

client = Client(app)
client.push(worker_class="HardWorker", args=["task", 5], queue="default")
```

---

## Architecture Comparison

| Concept | Ruby Sidekiq | Python Sidekiq |
|---------|-------------|----------------|
| Concurrency | Celluloid actors (v3) / threads (v4+) | `ThreadPoolExecutor` |
| Worker definition | `include Sidekiq::Worker` mixin | `@app.worker` decorator or `Worker` base class |
| Configuration | Module-level `configure_*` blocks | Constructor arguments |
| Connection pool | `connection_pool` gem | `redis-py` built-in pool |
| Middleware | Rack-style `yield` | Rack-style `yield_fn` callback |
| Testing | `Sidekiq::Testing.fake!` global | `TestMode.fake(app)` context manager |
| Scheduled polling | Celluloid actor | Daemon thread |
| Serialization | `JSON.dump` / `JSON.load` | `json.dumps` / `json.loads` |
| CLI | `bin/sidekiq` + `Sidekiq::CLI` | `sidekiq-py` + `sidekiq.cli` |

---

## Key Differences for Ruby Developers

1. **No `include` — use decorators**: Python uses `@app.worker()` decorator instead of `include Sidekiq::Worker`.

2. **No blocks — use context managers**: Ruby's `Sidekiq.redis { |conn| ... }` becomes Python's `with app.redis.connection() as conn:`.

3. **No implicit globals**: Ruby Sidekiq uses module-level state; Python Sidekiq uses an explicit `app` instance you pass around.

4. **No symbols**: Ruby's `queue: :critical` becomes Python's `queue="critical"`.

5. **Time intervals**: Ruby has `5.minutes`; Python uses seconds directly: `300`.

6. **Error handling**: Ruby uses `rescue`; Python uses `try/except`.

7. **Threading model**: Ruby Sidekiq uses threads (Celluloid actors in v3); Python Sidekiq uses `ThreadPoolExecutor` from the standard library.

8. **No ActiveRecord middleware**: Python version doesn't include ORM-specific middleware. Add your own for SQLAlchemy, Django ORM, etc.

---

## License

LGPL-3.0 — same as the original Ruby Sidekiq.
