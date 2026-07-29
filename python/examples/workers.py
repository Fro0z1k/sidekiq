"""
Example workers demonstrating both function-based and class-based styles.

Run with:
    sidekiq-py -r examples.workers -q default -q critical,3
"""

from sidekiq import Sidekiq, Worker

app = Sidekiq(redis_url="redis://localhost:6379/0")


# --- Function-based worker (Pythonic style) ---


@app.worker(queue="default", retry=5)
def send_welcome_email(user_id, email):
    """Send a welcome email to a new user."""
    print(f"Sending welcome email to {email} (user #{user_id})")


@app.worker(queue="critical", retry=10)
def process_payment(order_id, amount):
    """Process a payment — critical priority."""
    print(f"Processing payment: order #{order_id}, amount ${amount:.2f}")


# --- Class-based worker (closer to Ruby Sidekiq style) ---


@app.register
class ImageProcessor(Worker):
    queue = "default"
    retry_count = 3

    def perform(self, image_id, size):
        print(f"Resizing image #{image_id} to {size}")


@app.register
class ReportGenerator(Worker):
    queue = "critical"
    retry_count = 5

    def perform(self, report_type, user_id):
        print(f"Generating {report_type} report for user #{user_id}")


if __name__ == "__main__":
    # Enqueue some jobs
    jid1 = send_welcome_email.perform_async(1, "alice@example.com")
    print(f"Enqueued send_welcome_email: {jid1}")

    jid2 = process_payment.perform_async(42, 99.99)
    print(f"Enqueued process_payment: {jid2}")

    jid3 = ImageProcessor.perform_async(123, "thumbnail")
    print(f"Enqueued ImageProcessor: {jid3}")

    # Schedule for later (5 minutes from now)
    jid4 = send_welcome_email.perform_in(300, 2, "bob@example.com")
    print(f"Scheduled send_welcome_email: {jid4}")

    # Direct call (for testing)
    send_welcome_email(3, "carol@example.com")
