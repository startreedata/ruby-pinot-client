RSpec.describe "Pinot factory methods" do
  let(:sql_response) do
    '{"resultTable":{"dataSchema":{"columnDataTypes":["LONG"],"columnNames":["cnt"]},"rows":[[97889]]},"exceptions":[],"numServersQueried":1,"numServersResponded":1,"timeUsedMs":5}'
  end

  describe "Pinot.from_broker_list" do
    it "returns a Connection with SimpleBrokerSelector" do
      conn = Pinot.from_broker_list(["localhost:8000"])
      expect(conn).to be_a(Pinot::Connection)
      selector = conn.instance_variable_get(:@broker_selector)
      expect(selector).to be_a(Pinot::SimpleBrokerSelector)
    end

    it "executes SQL successfully" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .to_return(status: 200, body: sql_response)

      conn = Pinot.from_broker_list(["localhost:8000"])
      resp = conn.execute_sql("", "select count(*) from t")
      expect(resp).to be_a(Pinot::BrokerResponse)
    end
  end

  describe "Pinot.from_controller" do
    it "stops the factory HTTP client's reaper when controller discovery fails" do
      stub_request(:get, "http://localhost:9000/v2/brokers/tables?state=ONLINE")
        .to_return(status: 503)
      client = Pinot::HttpClient.new
      reaper = client.instance_variable_get(:@reaper)
      allow(Pinot::HttpClient).to receive(:new).and_return(client)

      expect { Pinot.from_controller("localhost:9000") }.to raise_error(Pinot::TransportError, /503/)
      expect(reaper.join(2)).to be(reaper)
    ensure
      client&.close
    end

    it "leaves a caller-supplied HTTP client open when controller discovery fails" do
      client = instance_double(Pinot::HttpClient, close: nil)
      allow(client).to receive(:get).and_raise(Errno::ECONNREFUSED)

      expect { Pinot.from_controller("localhost:9000", http_client: client) }.to raise_error(Errno::ECONNREFUSED)
      expect(client).not_to have_received(:close)
    end

    it "returns a Connection with ControllerBasedBrokerSelector" do
      stub_request(:get, "http://localhost:9000/v2/brokers/tables?state=ONLINE")
        .to_return(status: 200, body: '{"baseballStats":[{"port":8000,"host":"h1","instanceName":"Broker_h1_8000"}]}')

      allow(Pinot::ControllerBasedBrokerSelector).to receive(:new).and_wrap_original do |create, *args, **kwargs|
        create.call(*args, **kwargs).tap { |selector| allow(selector).to receive(:start_background_refresh) }
      end
      conn = Pinot.from_controller("localhost:9000")
      expect(conn).to be_a(Pinot::Connection)
      selector = conn.instance_variable_get(:@broker_selector)
      expect(selector).to be_a(Pinot::ControllerBasedBrokerSelector)
    end
  end

  describe "Pinot.from_config" do
    it "raises when no broker source specified" do
      config = Pinot::ClientConfig.new
      expect { Pinot.from_config(config) }.to raise_error(Pinot::ConfigurationError)
    end

    it "raises ConfigurationError via validate! when no broker source specified" do
      config = Pinot::ClientConfig.new
      expect { Pinot.from_config(config) }.to raise_error(
        Pinot::ConfigurationError,
        /ClientConfig requires at least one of/
      )
    end

    it "raises ConfigurationError when pool_size is less than 1" do
      config = Pinot::ClientConfig.new(broker_list: ["localhost:8000"], pool_size: 0)
      expect { config.validate! }.to raise_error(Pinot::ConfigurationError, /pool_size/)
    end

    it "raises ConfigurationError when keep_alive_timeout is non-positive" do
      config = Pinot::ClientConfig.new(broker_list: ["localhost:8000"], keep_alive_timeout: -1)
      expect { config.validate! }.to raise_error(Pinot::ConfigurationError, /keep_alive_timeout/)
    end

    it "passes extra_http_header to transport" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with(headers: { "X-Auth" => "token123" })
        .to_return(status: 200, body: sql_response)

      config = Pinot::ClientConfig.new(
        broker_list: ["localhost:8000"],
        extra_http_header: { "X-Auth" => "token123" }
      )
      conn = Pinot.from_config(config)
      conn.execute_sql("", "select count(*) from t")
    end

    it "sets use_multistage_engine on connection" do
      stub_request(:post, "http://localhost:8000/query/sql")
        .with { |r| JSON.parse(r.body)["queryOptions"].to_s.include?("useMultistageEngine=true") }
        .to_return(status: 200, body: sql_response)

      config = Pinot::ClientConfig.new(
        broker_list: ["localhost:8000"],
        use_multistage_engine: true
      )
      conn = Pinot.from_config(config)
      conn.execute_sql("", "select count(*) from t")
    end

    it "passes http_timeout to HttpClient as timeout:" do
      fake_client = instance_double(Pinot::HttpClient)
      expect(Pinot::HttpClient).to receive(:new)
                                     .with(timeout: 15, tls_config: nil, pool_size: nil, keep_alive_timeout: nil)
                                     .and_return(fake_client)

      config = Pinot::ClientConfig.new(
        broker_list: ["localhost:8000"],
        http_timeout: 15
      )
      Pinot.from_config(config)
    end

    it "passes pool_size and keep_alive_timeout to HttpClient" do
      fake_client = instance_double(Pinot::HttpClient)
      expect(Pinot::HttpClient).to receive(:new)
                                     .with(timeout: nil, tls_config: nil, pool_size: 10, keep_alive_timeout: 60)
                                     .and_return(fake_client)

      config = Pinot::ClientConfig.new(
        broker_list: ["localhost:8000"],
        pool_size: 10,
        keep_alive_timeout: 60
      )
      Pinot.from_config(config)
    end

    it "uses ZookeeperBrokerSelector when zookeeper_config is set" do
      fake_zk = double("FakeZK")
      allow(fake_zk).to receive(:register)
      allow(fake_zk).to receive_messages(get: [
                                           JSON.dump("mapFields" => { "myTable_OFFLINE" => { "Broker_host1_8000" => "ONLINE" } }),
                                           nil
                                         ], exists?: true)

      zk_config = Pinot::ZookeeperConfig.new(zk_path: "localhost:2181")
      config = Pinot::ClientConfig.new(zookeeper_config: zk_config)

      allow(Pinot::ZookeeperBrokerSelector).to receive(:new).and_wrap_original do |orig, **kwargs|
        orig.call(zk_client: fake_zk, **kwargs)
      end

      conn = Pinot.from_config(config)
      expect(conn).to be_a(Pinot::Connection)
      selector = conn.instance_variable_get(:@broker_selector)
      expect(selector).to be_a(Pinot::ZookeeperBrokerSelector)
    end

    it "passes query_timeout_ms to Connection and transport when zookeeper_config is set" do
      fake_zk = double("FakeZK")
      allow(fake_zk).to receive(:register)
      allow(fake_zk).to receive_messages(get: [
                                           JSON.dump("mapFields" => { "myTable_OFFLINE" => { "Broker_host1_8000" => "ONLINE" } }),
                                           nil
                                         ], exists?: true)

      zk_config = Pinot::ZookeeperConfig.new(zk_path: "localhost:2181")
      config = Pinot::ClientConfig.new(zookeeper_config: zk_config, query_timeout_ms: 5000)

      allow(Pinot::ZookeeperBrokerSelector).to receive(:new).and_wrap_original do |orig, **kwargs|
        orig.call(zk_client: fake_zk, **kwargs)
      end

      conn = Pinot.from_config(config)
      expect(conn.query_timeout_ms).to eq 5000

      transport = conn.instance_variable_get(:@transport)
      expect(transport.instance_variable_get(:@timeout_ms)).to eq 5000
    end

    it "passes max_retries and retry_interval_ms to transport when zookeeper_config is set" do
      fake_zk = double("FakeZK")
      allow(fake_zk).to receive(:register)
      allow(fake_zk).to receive_messages(get: [
                                           JSON.dump("mapFields" => { "myTable_OFFLINE" => { "Broker_host1_8000" => "ONLINE" } }),
                                           nil
                                         ], exists?: true)

      zk_config = Pinot::ZookeeperConfig.new(zk_path: "localhost:2181")
      config = Pinot::ClientConfig.new(
        zookeeper_config: zk_config,
        max_retries: 3,
        retry_interval_ms: 500
      )

      allow(Pinot::ZookeeperBrokerSelector).to receive(:new).and_wrap_original do |orig, **kwargs|
        orig.call(zk_client: fake_zk, **kwargs)
      end

      conn = Pinot.from_config(config)
      transport = conn.instance_variable_get(:@transport)
      expect(transport.instance_variable_get(:@max_retries)).to eq 3
      expect(transport.instance_variable_get(:@retry_interval_ms)).to eq 500
    end

    it "passes query_timeout_ms through to Connection" do
      config = Pinot::ClientConfig.new(
        broker_list: ["localhost:8000"],
        query_timeout_ms: 3000
      )
      conn = Pinot.from_config(config)
      expect(conn.query_timeout_ms).to eq 3000
    end

    it "uses GrpcTransport and SimpleBrokerSelector when grpc_config is set", skip: !defined?(Pinot::GrpcTransport) do
      grpc_cfg = Pinot::GrpcConfig.new(broker_list: ["grpc-host:8090"])
      config = Pinot::ClientConfig.new(grpc_config: grpc_cfg)

      conn = Pinot.from_config(config)

      expect(conn).to be_a(Pinot::Connection)

      transport = conn.instance_variable_get(:@transport)
      expect(transport).to be_a(Pinot::GrpcTransport)

      selector = conn.instance_variable_get(:@broker_selector)
      expect(selector).to be_a(Pinot::SimpleBrokerSelector)
      expect(selector.select_broker("")).to eq("grpc-host:8090")
    end

    it "passes query_timeout_ms to Connection when grpc_config is set" do
      grpc_cfg = Pinot::GrpcConfig.new(broker_list: ["localhost:8090"])
      config = Pinot::ClientConfig.new(grpc_config: grpc_cfg, query_timeout_ms: 7000)

      # Stub GrpcTransport and SimpleBrokerSelector so no real gRPC happens
      fake_transport = double("GrpcTransport")
      fake_selector  = instance_double(Pinot::SimpleBrokerSelector, init: nil)
      allow(Pinot::GrpcTransport).to receive(:new).and_return(fake_transport)
      allow(Pinot::SimpleBrokerSelector).to receive(:new).and_return(fake_selector)

      conn = Pinot.from_config(config)
      expect(conn.query_timeout_ms).to eq(7000)
    end
  end
end
