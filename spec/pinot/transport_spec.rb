RSpec.describe Pinot::JsonHttpTransport do
  let(:broker) { "localhost:8000" }
  let(:sql_response) do
    '{"resultTable":{"dataSchema":{"columnDataTypes":["LONG"],"columnNames":["cnt"]},"rows":[[97889]]},"exceptions":[],"numServersQueried":1,"numServersResponded":1,"timeUsedMs":5}'
  end

  def build_transport(extra_headers: {}, timeout_ms: nil)
    Pinot::JsonHttpTransport.new(
      http_client: Pinot::HttpClient.new,
      extra_headers: extra_headers,
      timeout_ms: timeout_ms
    )
  end

  describe "#execute success" do
    it "returns a BrokerResponse" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: sql_response, headers: { "Content-Type" => "application/json" })

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      resp = transport.execute(broker, req)
      expect(resp).to be_a(Pinot::BrokerResponse)
      expect(resp.result_table.get_long(0, 0)).to eq 97_889
    end
  end

  describe "#execute non-200" do
    it "raises on non-200 response" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 400, body: "")

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }.to raise_error(Pinot::TransportError, /400/)
    end

    it "raises QueryTimeoutError on HTTP 408" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 408, body: "")

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }.to raise_error(Pinot::QueryTimeoutError, /408/)
    end
  end

  describe "QueryTimeoutError from broker response exceptions" do
    def timeout_body(error_code, message)
      JSON.generate(
        "resultTable" => { "dataSchema" => { "columnDataTypes" => [], "columnNames" => [] }, "rows" => [] },
        "exceptions" => [{ "errorCode" => error_code, "message" => message }],
        "numServersQueried" => 1, "numServersResponded" => 0, "timeUsedMs" => 10_000
      )
    end

    it "raises QueryTimeoutError when errorCode is 250 (ExecutionTimeoutError)" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: timeout_body(250, "ExecutionTimeoutError"))

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }
        .to raise_error(Pinot::QueryTimeoutError, /ExecutionTimeoutError/)
    end

    it "raises QueryTimeoutError when errorCode is 400 (BrokerTimeoutError)" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: timeout_body(400, "BrokerTimeoutError"))

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }
        .to raise_error(Pinot::QueryTimeoutError, /BrokerTimeoutError/)
    end

    it "does not raise QueryTimeoutError for non-timeout exception codes" do
      body = JSON.generate(
        "resultTable" => { "dataSchema" => { "columnDataTypes" => ["LONG"], "columnNames" => ["cnt"] }, "rows" => [[0]] },
        "exceptions" => [{ "errorCode" => 200, "message" => "QueryExecutionError" }],
        "numServersQueried" => 1, "numServersResponded" => 1, "timeUsedMs" => 5
      )
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: body)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }.not_to raise_error
    end

    it "QueryTimeoutError is a subclass of TransportError" do
      expect(Pinot::QueryTimeoutError.ancestors).to include(Pinot::TransportError)
    end
  end

  describe "QueryTimeoutError from network timeout" do
    it "re-raises Net::ReadTimeout as QueryTimeoutError after retries exhausted" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_raise(Net::ReadTimeout)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }.to raise_error(Pinot::QueryTimeoutError)
    end

    it "re-raises Net::WriteTimeout as QueryTimeoutError after retries exhausted" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_raise(Net::WriteTimeout)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }.to raise_error(Pinot::QueryTimeoutError)
    end

    it "still retries Net::ReadTimeout before raising QueryTimeoutError" do
      call_count = 0
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return do
          call_count += 1
          raise Net::ReadTimeout if call_count < 3

          { status: 200, body: sql_response }
        end

      transport = described_class.new(
        http_client: Pinot::HttpClient.new,
        max_retries: 2,
        retry_interval_ms: 0
      )
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect(transport.execute(broker, req)).to be_a(Pinot::BrokerResponse)
      expect(call_count).to eq 3
    end
  end

  describe "trace header" do
    it "includes trace=true in body when trace is true" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with { |r| JSON.parse(r.body)["trace"] == "true" }
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", true, false)
      transport.execute(broker, req)
    end

    it "does not include trace when false" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with { |r| !JSON.parse(r.body).key?("trace") }
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      transport.execute(broker, req)
    end
  end

  describe "query options" do
    it "includes useMultistageEngine=true when flag is set" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with { |r| JSON.parse(r.body)["queryOptions"].to_s.include?("useMultistageEngine=true") }
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, true)
      transport.execute(broker, req)
    end

    it "includes timeoutMs when timeout_ms is set" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with { |r| JSON.parse(r.body)["queryOptions"].to_s.include?("timeoutMs=5000") }
        .to_return(status: 200, body: sql_response)

      transport = build_transport(timeout_ms: 5000)
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      transport.execute(broker, req)
    end

    it "includes timeoutMs from request.query_timeout_ms when set" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with { |r| JSON.parse(r.body)["queryOptions"].to_s.include?("timeoutMs=5000") }
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false, 5000)
      transport.execute(broker, req)
    end

    it "does not include timeoutMs when request.query_timeout_ms is nil" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with { |r| !JSON.parse(r.body)["queryOptions"].to_s.include?("timeoutMs") }
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false, nil)
      transport.execute(broker, req)
    end
  end

  describe "headers" do
    it "sets Content-Type header" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with(headers: { "Content-Type" => "application/json; charset=utf-8" })
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      transport.execute(broker, req)
    end

    it "sets X-Correlation-Id header" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with { |r| !r.headers["X-Correlation-Id"].to_s.empty? }
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      transport.execute(broker, req)
    end

    it "forwards extra headers" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with(headers: { "X-Custom" => "value" })
        .to_return(status: 200, body: sql_response)

      transport = build_transport(extra_headers: { "X-Custom" => "value" })
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      transport.execute(broker, req)
    end

    it "merges per-request headers with global extra_headers" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with(headers: { "X-Global" => "global", "X-Request" => "request" })
        .to_return(status: 200, body: sql_response)

      transport = build_transport(extra_headers: { "X-Global" => "global" })
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      transport.execute(broker, req, extra_request_headers: { "X-Request" => "request" })
    end

    it "per-request headers override global extra_headers for the same key" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with(headers: { "X-Auth" => "new-token" })
        .to_return(status: 200, body: sql_response)

      transport = build_transport(extra_headers: { "X-Auth" => "old-token" })
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      transport.execute(broker, req, extra_request_headers: { "X-Auth" => "new-token" })
    end

    it "works with empty extra_request_headers (default)" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }.not_to raise_error
    end
  end

  describe "URL building" do
    it "prepends http:// when no scheme" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "q", false, false)
      transport.execute("localhost:8000", req)
    end

    it "keeps https:// scheme" do
      stub_request(:post, "https://localhost:8000/query/sql")
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("sql", "q", false, false)
      transport.execute("https://localhost:8000", req)
    end

    it "uses /query for pql format" do
      stub_request(:post, "http://localhost:8000/query")
        .to_return(status: 200, body: sql_response)

      transport = build_transport
      req = Pinot::Request.new("pql", "q", false, false)
      transport.execute("localhost:8000", req)
    end
  end

  describe "invalid JSON response" do
    [nil, [], "ProcessingException"].each do |value|
      it "raises TransportError for a top-level JSON #{value.class}" do
        stub_request(:post, "http://#{broker}/query/sql")
          .to_return(status: 200, body: JSON.generate(value))

        transport = build_transport
        req = Pinot::Request.new("sql", "q", false, false)
        expect { transport.execute(broker, req) }.to raise_error(Pinot::TransportError, /JSON object/)
      ensure
        transport&.http_client&.close
      end
    end

    it "raises on non-JSON body" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: "ProcessingException", headers: { "Content-Type" => "application/json" })

      transport = build_transport
      req = Pinot::Request.new("sql", "q", false, false)
      expect { transport.execute(broker, req) }.to raise_error(/unexpected (token|character)/i)
    end
  end

  describe "logging" do
    it "logs an error at error level on non-200 response" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 500, body: "")

      spy_logger = instance_double(Logger)
      allow(spy_logger).to receive(:debug)
      expect(spy_logger).to receive(:error).with(/500/)

      transport = described_class.new(
        http_client: Pinot::HttpClient.new,
        logger: spy_logger
      )
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      expect { transport.execute(broker, req) }.to raise_error(/500/)
    end

    it "logs a debug message before the HTTP call" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: sql_response)

      spy_logger = instance_double(Logger)
      expect(spy_logger).to receive(:debug).with(/localhost:8000/)

      transport = described_class.new(
        http_client: Pinot::HttpClient.new,
        logger: spy_logger
      )
      req = Pinot::Request.new("sql", "select count(*) from t", false, false)
      transport.execute(broker, req)
    end
  end

  describe "retry logic" do
    let(:req) { Pinot::Request.new("sql", "select count(*) from t", false, false) }

    def build_retry_transport(max_retries:, retry_interval_ms: 0, http_client: nil)
      Pinot::JsonHttpTransport.new(
        http_client: http_client || Pinot::HttpClient.new,
        max_retries: max_retries,
        retry_interval_ms: retry_interval_ms
      )
    end

    it "does not retry when max_retries is 0 (default)" do
      call_count = 0
      stub_request(:post, "http://localhost:8000/query/sql").to_raise(Errno::ECONNRESET)

      transport = build_retry_transport(max_retries: 0)
      allow(transport).to receive(:sleep)

      expect do
        transport.execute(broker, req)
      rescue Errno::ECONNRESET
        call_count += 1
        raise
      end.to raise_error(Errno::ECONNRESET)

      expect(call_count).to eq(1)
      expect(transport).not_to have_received(:sleep)
    end

    it "retries on Errno::ECONNRESET up to max_retries times then raises" do
      stub_request(:post, "http://localhost:8000/query/sql").to_raise(Errno::ECONNRESET)

      transport = build_retry_transport(max_retries: 2, retry_interval_ms: 0)
      allow(transport).to receive(:sleep)

      expect { transport.execute(broker, req) }.to raise_error(Errno::ECONNRESET)
      # 1 initial attempt + 2 retries = 3 total requests
      expect(WebMock).to have_requested(:post, "http://localhost:8000/query/sql").times(3)
    end

    it "succeeds on second attempt after first raises Errno::ECONNRESET" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_raise(Errno::ECONNRESET).then
        .to_return(status: 200, body: sql_response)

      transport = build_retry_transport(max_retries: 1, retry_interval_ms: 0)
      allow(transport).to receive(:sleep)

      resp = transport.execute(broker, req)
      expect(resp).to be_a(Pinot::BrokerResponse)
      expect(resp.result_table.get_long(0, 0)).to eq(97_889)
    end

    it "retries on HTTP 503 response and raises BrokerUnavailableError when exhausted" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 503, body: "")

      transport = build_retry_transport(max_retries: 1, retry_interval_ms: 0)
      allow(transport).to receive(:sleep)

      expect { transport.execute(broker, req) }.to raise_error(Pinot::BrokerUnavailableError)
    end

    it "retries on HTTP 503 and succeeds on retry" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 503, body: "").then
        .to_return(status: 200, body: sql_response)

      transport = build_retry_transport(max_retries: 1, retry_interval_ms: 0)
      allow(transport).to receive(:sleep)

      resp = transport.execute(broker, req)
      expect(resp).to be_a(Pinot::BrokerResponse)
    end

    it "raises RateLimitError on HTTP 429" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 429, body: "Too Many Requests")

      transport = build_retry_transport(max_retries: 0)
      expect { transport.execute(broker, req) }.to raise_error(Pinot::RateLimitError, /429/)
    end

    it "retries on HTTP 429 and succeeds on retry" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 429, body: "").then
        .to_return(status: 200, body: sql_response)

      transport = build_retry_transport(max_retries: 1, retry_interval_ms: 0)
      allow(transport).to receive(:sleep)

      resp = transport.execute(broker, req)
      expect(resp).to be_a(Pinot::BrokerResponse)
    end

    it "raises BrokerUnavailableError on HTTP 504" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 504, body: "Gateway Timeout")

      transport = build_retry_transport(max_retries: 0)
      expect { transport.execute(broker, req) }.to raise_error(Pinot::BrokerUnavailableError, /504/)
    end

    it "uses exponential backoff (sleeps double each attempt)" do
      stub_request(:post, "http://localhost:8000/query/sql").to_raise(Errno::ECONNRESET)

      transport = build_retry_transport(max_retries: 3, retry_interval_ms: 200)
      sleep_calls = []
      allow(transport).to receive(:sleep) { |s| sleep_calls << s }

      expect { transport.execute(broker, req) }.to raise_error(Errno::ECONNRESET)

      # After attempt 1: sleep 200ms * 2^0 = 0.2s
      # After attempt 2: sleep 200ms * 2^1 = 0.4s
      # After attempt 3: sleep 200ms * 2^2 = 0.8s
      expect(sleep_calls).to eq([0.2, 0.4, 0.8])
    end
  end
end

RSpec.describe Pinot::HttpClient do
  let(:url) { "http://localhost:8000/query/sql" }

  def make_fake_http(response)
    http = double("Net::HTTP")
    allow(http).to receive(:use_ssl=)
    allow(http).to receive(:open_timeout=)
    allow(http).to receive(:read_timeout=)
    allow(http).to receive(:write_timeout=)
    allow(http).to receive(:keep_alive_timeout=)
    allow(http).to receive(:finish)
    allow(http).to receive_messages(start: http, request: response)
    http
  end

  def make_response(body = "ok")
    resp = double("Net::HTTPResponse")
    allow(resp).to receive_messages(code: "200", body: body)
    resp
  end

  describe "connection reuse" do
    it "reuses a single Net::HTTP connection across multiple requests" do
      stub_request(:post, url).to_return(status: 200, body: "ok")

      fake_http = make_fake_http(make_response)
      expect(Net::HTTP).to receive(:new).once.and_return(fake_http)

      client = described_class.new
      3.times { client.post(url, body: '{"sql":"select 1"}', headers: {}) }
    end
  end

  describe "error discards connection" do
    it "creates a fresh connection after a request raises an error" do
      stub_request(:post, url).to_return(status: 200, body: "ok")

      first_http = double("Net::HTTP first")
      allow(first_http).to receive(:use_ssl=)
      allow(first_http).to receive(:start).and_return(first_http)
      allow(first_http).to receive(:finish)
      allow(first_http).to receive(:request).and_raise(Errno::ECONNRESET)

      second_http = make_fake_http(make_response)

      expect(Net::HTTP).to receive(:new).twice.and_return(first_http, second_http)

      client = described_class.new

      expect { client.post(url, body: '{"sql":"select 1"}', headers: {}) }.to raise_error(Errno::ECONNRESET)
      client.post(url, body: '{"sql":"select 1"}', headers: {})
    end
  end

  describe "configurable pool_size" do
    it "respects a custom pool_size" do
      client = described_class.new(pool_size: 2)
      key = "localhost:8000"

      connections = Array.new(3) { double("Net::HTTP", finish: nil) }
      connections.each { |http| client.send(:checkin, key, http) }

      pool_size = client.instance_variable_get(:@pool).values.map(&:size).sum
      expect(pool_size).to eq(2)
      expect(connections.last).to have_received(:finish)
    end

    it "respects a custom keep_alive_timeout" do
      client = described_class.new(keep_alive_timeout: 5)
      key = "localhost:8000"
      base_time = 1_000_000.0

      http = double("Net::HTTP", finish: nil)
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time)
      client.send(:checkin, key, http)

      # 4 seconds later — still fresh (TTL is 5s)
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time + 4)
      client.send(:reap_stale_connections)
      expect(http).not_to have_received(:finish)

      # 6 seconds later — now stale
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time + 6)
      client.send(:reap_stale_connections)
      expect(http).to have_received(:finish)
    end
  end

  describe "pool cap" do
    it "caps the pool at DEFAULT_POOL_SIZE connections by default" do
      client = described_class.new
      key = "localhost:8000"
      URI.parse(url)

      # Checkin DEFAULT_POOL_SIZE + 1 connections — the last one should be finished, not pooled
      n = Pinot::HttpClient::DEFAULT_POOL_SIZE + 1
      connections = Array.new(n) { double("Net::HTTP", finish: nil) }
      connections.each { |http| client.send(:checkin, key, http) }

      # Pool stores PoolEntry objects; count entries across all keys
      pool_size = client.instance_variable_get(:@pool).values.map(&:size).sum
      expect(pool_size).to eq(Pinot::HttpClient::DEFAULT_POOL_SIZE)

      # The overflow connection should have been finished
      expect(connections.last).to have_received(:finish)
    end
  end

  describe "TTL eviction" do
    let(:client) { described_class.new }
    let(:key) { "localhost:8000" }
    let(:base_time) { 1_000_000.0 }

    it "closes a stale connection on checkout and opens a new one" do
      stale_http = double("Net::HTTP stale", finish: nil)
      fresh_http = make_fake_http(make_response)

      # Checkin at base_time
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time)
      client.send(:checkin, key, stale_http)

      # Checkout after TTL has passed — stale entry should be closed, new connection opened
      expired_time = base_time + Pinot::HttpClient::DEFAULT_KEEP_ALIVE_TIMEOUT
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(expired_time)
      expect(Net::HTTP).to receive(:new).once.and_return(fresh_http)

      result = client.send(:checkout, key, URI.parse(url))

      expect(stale_http).to have_received(:finish)
      expect(result).to eq(fresh_http)
    end

    it "reuses a fresh connection on checkout without opening a new one" do
      real_http = make_fake_http(make_response)

      # Checkin and checkout at the same time
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time)
      client.send(:checkin, key, real_http)

      expect(Net::HTTP).not_to receive(:new)
      result = client.send(:checkout, key, URI.parse(url))

      expect(result).to eq(real_http)
    end

    it "reaper closes idle connections and empties the pool" do
      http1 = double("Net::HTTP 1", finish: nil)
      http2 = double("Net::HTTP 2", finish: nil)

      # Checkin both connections at base_time
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time)
      client.send(:checkin, key, http1)
      client.send(:checkin, key, http2)

      # Advance time past TTL and trigger the reaper
      expired_time = base_time + Pinot::HttpClient::DEFAULT_KEEP_ALIVE_TIMEOUT
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(expired_time)
      client.send(:reap_stale_connections)

      expect(http1).to have_received(:finish)
      expect(http2).to have_received(:finish)

      pool_size = client.instance_variable_get(:@pool).values.map(&:size).sum
      expect(pool_size).to eq(0)
    end

    it "keeps fresh connections in the pool when TTL has not elapsed" do
      http = double("Net::HTTP fresh", finish: nil)

      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time)
      client.send(:checkin, key, http)

      # Reap before TTL expires — connection should remain
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time + 1)
      client.send(:reap_stale_connections)

      expect(http).not_to have_received(:finish)
      pool_size = client.instance_variable_get(:@pool).values.map(&:size).sum
      expect(pool_size).to eq(1)
    end
  end

  describe "#close" do
    it "finishes all pooled connections and clears the pool" do
      client = described_class.new
      conn1 = double("Net::HTTP", finish: nil)
      conn2 = double("Net::HTTP", finish: nil)
      client.send(:checkin, "localhost:8000", conn1)
      client.send(:checkin, "localhost:8000", conn2)

      client.close

      expect(conn1).to have_received(:finish)
      expect(conn2).to have_received(:finish)
      pool_size = client.instance_variable_get(:@pool).values.map(&:size).sum
      expect(pool_size).to eq(0)
    end

    it "finishes a connection returned after close without losing the response" do
      client = described_class.new
      response = make_response
      http = make_fake_http(response)
      allow(Net::HTTP).to receive(:new).and_return(http)
      allow(http).to receive(:request) do
        client.close
        response
      end

      expect(client.get(url)).to be(response)
      expect(http).to have_received(:finish).once
      expect(client.instance_variable_get(:@pool)).to be_empty
    end

    it "does not raise when reaper.kill raises during close" do
      client = described_class.new
      reaper = instance_double(Thread)
      allow(reaper).to receive(:kill).and_raise(ThreadError, "already dead")
      client.instance_variable_set(:@reaper, reaper)
      expect { client.close }.not_to raise_error
    end

    it "does not raise when finish raises during close" do
      client = described_class.new
      conn = double("Net::HTTP")
      allow(conn).to receive(:finish).and_raise(IOError, "already closed")
      client.send(:checkin, "localhost:8000", conn)

      expect { client.close }.not_to raise_error
    end
  end

  describe "rescue paths in pool management" do
    let(:client) { described_class.new(pool_size: 1) }
    let(:key)    { "localhost:8000" }

    it "does not raise when finish raises on pool-overflow eviction" do
      conn1 = double("Net::HTTP 1", finish: nil)
      conn2 = double("Net::HTTP 2")
      allow(conn2).to receive(:finish).and_raise(IOError, "already closed")
      client.send(:checkin, key, conn1)
      expect { client.send(:checkin, key, conn2) }.not_to raise_error
    end

    it "does not raise when finish raises on stale-connection eviction during checkout" do
      stale_conn = double("Net::HTTP stale")
      allow(stale_conn).to receive(:finish).and_raise(IOError, "already closed")
      base_time = 100.0
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time)
      client.send(:checkin, key, stale_conn)

      expired_time = base_time + Pinot::HttpClient::DEFAULT_KEEP_ALIVE_TIMEOUT
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(expired_time)
      fresh_conn = double("Net::HTTP fresh", start: nil, open_timeout: nil, read_timeout: nil, write_timeout: nil)
      allow(fresh_conn).to receive(:"open_timeout=")
      allow(fresh_conn).to receive(:"read_timeout=")
      allow(fresh_conn).to receive(:"write_timeout=")
      allow(fresh_conn).to receive(:use_ssl=)
      allow(fresh_conn).to receive(:start).and_return(fresh_conn)
      allow(Net::HTTP).to receive(:new).and_return(fresh_conn)
      expect { client.send(:checkout, key, URI.parse("http://localhost:8000")) }.not_to raise_error
      expect(stale_conn).to have_received(:finish)
    end

    it "does not raise when finish raises on stale-connection eviction during reap" do
      conn = double("Net::HTTP stale")
      allow(conn).to receive(:finish).and_raise(IOError, "already closed")
      base_time = 100.0
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(base_time)
      client.send(:checkin, key, conn)

      expired_time = base_time + Pinot::HttpClient::DEFAULT_KEEP_ALIVE_TIMEOUT
      allow(Process).to receive(:clock_gettime).with(Process::CLOCK_MONOTONIC).and_return(expired_time)
      expect { client.send(:reap_stale_connections) }.not_to raise_error
      expect(conn).to have_received(:finish)
    end

    it "swallows finish errors when an inner error propagates from with_connection" do
      conn = double("Net::HTTP")
      allow(conn).to receive(:finish).and_raise(IOError, "already closed")
      allow(conn).to receive(:request).and_raise(Errno::ECONNRESET)
      allow(conn).to receive(:open_timeout=)
      allow(conn).to receive(:read_timeout=)
      allow(conn).to receive(:write_timeout=)
      allow(conn).to receive(:use_ssl=)
      allow(conn).to receive(:start).and_return(conn)
      allow(Net::HTTP).to receive(:new).and_return(conn)
      transport = Pinot::JsonHttpTransport.new(http_client: described_class.new)
      expect do
        transport.execute("localhost:8000", Pinot::Request.new("sql", "SELECT 1", false, false))
      end.to raise_error(Errno::ECONNRESET)
    end
  end

  describe "timeout configuration" do
    it "sets open_timeout, read_timeout, and write_timeout when timeout is provided" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: "{}")

      http_double = instance_double(Net::HTTP)
      allow(Net::HTTP).to receive(:new).and_return(http_double)
      allow(http_double).to receive(:use_ssl=)
      allow(http_double).to receive(:open_timeout=)
      allow(http_double).to receive(:read_timeout=)
      allow(http_double).to receive(:write_timeout=)
      allow(http_double).to receive(:keep_alive_timeout=)
      allow(http_double).to receive(:finish)
      allow(http_double).to receive_messages(start: http_double,
                                             request: instance_double(
                                               Net::HTTPResponse, code: "200", body: "{}"
                                             ))

      client = described_class.new(timeout: 5)
      client.post("http://localhost:8000/query/sql", body: "{}")

      expect(http_double).to have_received(:open_timeout=).with(5)
      expect(http_double).to have_received(:read_timeout=).with(5)
      expect(http_double).to have_received(:write_timeout=).with(5)
    end

    it "does not set any timeout when timeout is nil" do
      http_double = instance_double(Net::HTTP)
      allow(Net::HTTP).to receive(:new).and_return(http_double)
      allow(http_double).to receive(:use_ssl=)
      allow(http_double).to receive(:open_timeout=)
      allow(http_double).to receive(:read_timeout=)
      allow(http_double).to receive(:write_timeout=)
      allow(http_double).to receive(:keep_alive_timeout=)
      allow(http_double).to receive(:finish)
      allow(http_double).to receive_messages(start: http_double,
                                             request: instance_double(
                                               Net::HTTPResponse, code: "200", body: "{}"
                                             ))

      client = described_class.new
      client.post("http://localhost:8000/query/sql", body: "{}")

      expect(http_double).not_to have_received(:open_timeout=)
      expect(http_double).not_to have_received(:read_timeout=)
      expect(http_double).not_to have_received(:write_timeout=)
    end
  end

  describe "TLS configuration" do
    def build_mock_http
      mock_http = instance_double(Net::HTTP)
      allow(mock_http).to receive(:use_ssl=)
      allow(mock_http).to receive(:verify_mode=)
      allow(mock_http).to receive(:cert_store=)
      allow(mock_http).to receive(:cert=)
      allow(mock_http).to receive(:key=)
      allow(mock_http).to receive(:open_timeout=)
      allow(mock_http).to receive(:read_timeout=)
      allow(mock_http).to receive(:write_timeout=)
      allow(mock_http).to receive(:keep_alive_timeout=)
      allow(mock_http).to receive(:finish)
      mock_response = instance_double(Net::HTTPResponse, code: "200", body: "{}")
      allow(mock_http).to receive_messages(start: mock_http, request: mock_response)
      allow(Net::HTTP).to receive(:new).and_return(mock_http)
      mock_http
    end

    describe "when tls_config has insecure_skip_verify: true" do
      it "configures Net::HTTP with VERIFY_NONE for HTTPS URLs" do
        tls = Pinot::TlsConfig.new(insecure_skip_verify: true)
        client = described_class.new(tls_config: tls)
        mock_http = build_mock_http

        client.get("https://localhost:8000/query/sql")

        expect(mock_http).to have_received(:use_ssl=).with(true)
        expect(mock_http).to have_received(:verify_mode=).with(OpenSSL::SSL::VERIFY_NONE)
      end
    end

    describe "when tls_config is nil (default)" do
      it "does not apply SSL config for HTTP URLs" do
        client = described_class.new
        mock_http = build_mock_http

        client.get("http://localhost:8000/query/sql")

        expect(mock_http).to have_received(:use_ssl=).with(false)
        expect(mock_http).not_to have_received(:verify_mode=)
      end
    end

    describe "HTTPS URL sets use_ssl = true" do
      it "sets use_ssl=true when URL scheme is https" do
        client = described_class.new
        mock_http = build_mock_http

        client.get("https://localhost:8000/query/sql")

        expect(mock_http).to have_received(:use_ssl=).with(true)
      end
    end

    describe "TLS config with insecure_skip_verify: false" do
      it "sets VERIFY_PEER (not VERIFY_NONE)" do
        tls = Pinot::TlsConfig.new(insecure_skip_verify: false)
        client = described_class.new(tls_config: tls)
        mock_http = build_mock_http

        client.get("https://localhost:8000/query/sql")

        expect(mock_http).to have_received(:verify_mode=).with(OpenSSL::SSL::VERIFY_PEER)
        expect(mock_http).not_to have_received(:verify_mode=).with(OpenSSL::SSL::VERIFY_NONE)
      end
    end

    describe "TLS config with CA cert + client cert + client key all set" do
      it "configures cert_store, cert, and key on the Net::HTTP object" do
        File.expand_path("../../fixtures/ca.pem", __dir__)
        File.expand_path("../../fixtures/client.crt", __dir__)
        File.expand_path("../../fixtures/client.key", __dir__)

        # Create temporary fake cert files for the test
        require "tmpdir"
        Dir.mktmpdir do |dir|
          fake_ca = File.join(dir, "ca.pem")
          fake_cert = File.join(dir, "client.crt")
          fake_key = File.join(dir, "client.key")

          # Generate a minimal self-signed cert/key pair for testing
          key = OpenSSL::PKey::RSA.new(2048)
          cert = OpenSSL::X509::Certificate.new
          cert.version = 2
          cert.serial = 1
          cert.subject = OpenSSL::X509::Name.parse("/CN=test")
          cert.issuer = cert.subject
          cert.public_key = key.public_key
          cert.not_before = Time.now - 1
          cert.not_after = Time.now + 3600
          cert.sign(key, OpenSSL::Digest.new("SHA256"))

          File.write(fake_ca, cert.to_pem)
          File.write(fake_cert, cert.to_pem)
          File.write(fake_key, key.to_pem)

          tls = Pinot::TlsConfig.new(
            ca_cert_file: fake_ca,
            client_cert_file: fake_cert,
            client_key_file: fake_key,
            insecure_skip_verify: false
          )
          client = described_class.new(tls_config: tls)
          mock_http = build_mock_http

          client.get("https://localhost:8000/query/sql")

          expect(mock_http).to have_received(:use_ssl=).with(true)
          expect(mock_http).to have_received(:cert_store=)
          expect(mock_http).to have_received(:cert=)
          expect(mock_http).to have_received(:key=)
          expect(mock_http).to have_received(:verify_mode=).with(OpenSSL::SSL::VERIFY_PEER)
        end
      end
    end
  end
end

RSpec.describe Pinot::JsonHttpTransport, "build_query_options precedence" do
  let(:sql_response) do
    '{"resultTable":{"dataSchema":{"columnDataTypes":["LONG"],"columnNames":["cnt"]},"rows":[[1]]},"exceptions":[],"numServersQueried":1,"numServersResponded":1,"timeUsedMs":1}'
  end

  it "sends only the request timeout when it overrides the transport default" do
    stub_request(:post, "http://localhost:8000/query/sql")
      .with do |r|
        JSON.parse(r.body)["queryOptions"].split(";").grep(/\AtimeoutMs=/) == ["timeoutMs=7777"]
      end
      .to_return(status: 200, body: sql_response)

    transport = described_class.new(
      http_client: Pinot::HttpClient.new,
      timeout_ms: 5000
    )
    req = Pinot::Request.new("sql", "select 1", false, false, 7777)
    transport.execute("localhost:8000", req)
  end
end
