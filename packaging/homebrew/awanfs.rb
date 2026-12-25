class Awanfs < Formula
  desc "S3-compatible object storage server with WORM needle volumes"
  homepage "https://github.com/iskandarnorazli/Awanfs"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.3.0/awanfs-aarch64-apple-darwin",
          using: :nounzip
      sha256 "7021941a8b6965d1c1b7afdfa6bd37490a702c0e37cd9af5936f34a5160a32a7"
    end

    on_intel do
      url "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.3.0/awanfs-0.3.0-src.tar.gz"
      sha256 "a6ef81ee40ffa9b71a0ac7bb9fb80838e9d259d08616b0c0058aba4460daeb37"

      depends_on "rust" => :build
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.3.0/awanfs-aarch64-unknown-linux-musl",
          using: :nounzip
      sha256 "ecfdd759686fcf481a00f070cdbbeb83c23daf69f3920915994aed0a05deed7b"
    end

    on_intel do
      url "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.3.0/awanfs-x86_64-unknown-linux-musl",
          using: :nounzip
      sha256 "16cff60d4214cf47be0fac7dd79230e1188d1a53a4873a8bb6f84c9afd2e1d39"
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
