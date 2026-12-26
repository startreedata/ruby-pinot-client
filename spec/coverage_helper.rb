require "coverage"
require "erb"
require "fileutils"
require "json"

Coverage.start

at_exit do
  root = File.expand_path("..", __dir__)
  output = File.join(root, "coverage")
  FileUtils.mkdir_p(output)
  result = Coverage.result
  coverage = {}

  # Track unloaded files too, excluding generated protobuf and the optional gRPC transport.
  Dir.glob("lib/**/*.rb", base: root).each do |file|
    next if file.start_with?("lib/pinot/proto/") || file == "lib/pinot/grpc_transport.rb"

    path = File.join(root, file)
    coverage[file] = result.fetch(path) { Coverage.line_stub(path) }
  end

  File.write(File.join(output, "coverage.json"), JSON.generate(coverage))
  File.open(File.join(output, "lcov.info"), "w") do |lcov|
    coverage.each do |file, lines|
      lcov.puts "SF:./#{file}"
      lines.each_with_index { |hits, i| lcov.puts "DA:#{i + 1},#{hits}" if hits }
      lcov.puts "LF:#{lines.compact.size}", "LH:#{lines.compact.count(&:positive?)}", "end_of_record"
    end
  end

  counts = coverage.values.flatten.compact
  abort "No executable lines found for coverage" if counts.empty?

  covered = counts.count(&:positive?)
  percent = 100.0 * covered / counts.size
  summary = "Line coverage: #{covered} / #{counts.size} (#{percent.truncate(2)}%)"
  RSpec.configuration.output_stream.puts summary

  File.open(File.join(output, "index.html"), "w") do |html|
    html.puts "<!doctype html><meta charset='utf-8'><title>Pinot coverage</title><h1>#{summary}</h1>"
    coverage.each do |file, lines|
      html.puts "<details><summary>#{ERB::Util.html_escape(file)} (#{lines.count(0)} missed)</summary><pre>"
      File.foreach(File.join(root, file)).with_index do |source, i|
        row = format("%<number>4d %<hits>6s  %<source>s", number: i + 1, hits: lines[i], source: ERB::Util.html_escape(source.chomp))
        html.puts lines[i] == 0 ? "<mark>#{row}</mark>" : row
      end
      html.puts "</pre></details>"
    end
  end

  minimum = Float(ENV.fetch("COVERAGE_MIN", 0))
  abort "Line coverage is below #{minimum}%" if percent < minimum
end
