class Awanfs < Formula
  desc "S3-compatible object storage server with WORM needle volumes"
  homepage "https://github.com/iskandarnorazli/Awanfs"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.4.0/awanfs-aarch64-apple-darwin",
          using: :nounzip
      sha256 "95905d0301c56749365fa09423b52cf876ff6a1538b47eee029bb432df691914"
    end

    on_intel do
      url "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.4.0/awanfs-0.4.0-src.tar.gz"
      sha256 "da76b35e8c652f371c422992b0e75a8d76f21ec9576ce8105b70e156973f509b"

      depends_on "rust" => :build
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.4.0/awanfs-aarch64-unknown-linux-musl",
          using: :nounzip
      sha256 "9366c51b8c4e4c0963bb89d7b394bf33e5e978ea3df5500cde563b13f85f1627"
    end

    on_intel do
      url "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.4.0/awanfs-x86_64-unknown-linux-musl",
          using: :nounzip
      sha256 "09cc5e03711dda81594c824a350c1ed4157bcb9d18b6f1f7117a7b624228e4c1"
    end
  end

  allow_network_access! :test

  def install
    if OS.mac? && Hardware::CPU.intel?
      ENV["AWANFS_GIT_COMMIT"] = (buildpath/"COMMIT").read.strip if (buildpath/"COMMIT").exist?
      system "cargo", "install", "--offline", *std_cargo_args(path: "server")
    elsif OS.mac?
      bin.install "awanfs-aarch64-apple-darwin" => "awanfs"
    elsif Hardware::CPU.arm?
      bin.install "awanfs-aarch64-unknown-linux-musl" => "awanfs"
    else
      bin.install "awanfs-x86_64-unknown-linux-musl" => "awanfs"
    end

    (var/"awanfs").mkpath
    (var/"log").mkpath
    (etc/"awanfs").mkpath
  end

  def caveats
    <<~EOS
      AwanFS refuses to start without credentials or a config file.
      Before starting the background service, create a 0600 config file:
        awanfs init-config > #{etc}/awanfs/awanfs.toml
        chmod 600 #{etc}/awanfs/awanfs.toml

      Then start the service with:
        brew services start awanfs

      Data directory: #{var}/awanfs
      Log file:       #{var}/log/awanfs.log
    EOS
  end

  service do
    run [
      opt_bin/"awanfs",
      "--port",
      "9000",
      "--data-dir",
      var/"awanfs",
      "--config",
      etc/"awanfs/awanfs.toml",
    ]
    keep_alive true
    working_dir var/"awanfs"
    log_path var/"log/awanfs.log"
    error_log_path var/"log/awanfs.log"
  end

  test do
    assert_match "awanfs #{version} ", shell_output("#{bin}/awanfs --version")

    port = free_port
    data_dir = testpath/"data"
    log_file = testpath/"awanfs.log"
    env = {
      "AWANFS_ACCESS_KEY" => "brewtestkey",
      "AWANFS_SECRET_KEY" => "brewtestsecret0123456789abcdef01",
    }

    pid = spawn(
      env,
      (bin/"awanfs").to_s,
      "--listen",
      "127.0.0.1",
      "--port",
      port.to_s,
      "--data-dir",
      data_dir.to_s,
      [:out, :err] => log_file.to_s,
    )

    begin
      sleep 0.5
      output = shell_output(
        "curl -fsS --retry 20 --retry-all-errors --retry-delay 1 " \
        "http://127.0.0.1:#{port}/_awanfs/health/ready",
      )
      assert_equal "ready", output.strip

      Process.kill("TERM", pid)
      _, status = Process.wait2(pid)
      assert_equal 0, status.exitstatus
      pid = nil
    ensure
      if pid
        begin
          Process.kill("TERM", pid)
          Process.wait(pid)
        rescue Errno::ESRCH, Errno::ECHILD
          nil
        end
      end
    end
  end
end
