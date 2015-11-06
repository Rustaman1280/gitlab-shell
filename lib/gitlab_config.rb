require 'yaml'
require 'cgi'

class GitlabConfig
  attr_reader :config

  def initialize
    @config = YAML.load_file(File.join(ROOT_PATH, 'config.yml'))
  end

  def home
    ENV['HOME']
  end

  def repos_path
    @config['repos_path'] ||= File.join(home, "repositories")
  end

  def auth_file
    @config['auth_file'] ||= File.join(home, ".ssh/authorized_keys")
  end

  def secret_file
    @config['secret_file'] ||= File.join(ROOT_PATH, '.gitlab_shell_secret')
  end

  def gitlab_url
    gitlab_url = @config['gitlab_url']
    gitlab_socket = @config['gitlab_socket']
    if !gitlab_url.empty?  &&  !gitlab_socket.empty?
      raise "Only one of gitlab_url or gitlab_socket can be non-empty"
    end
    url = gitlab_url
    if !url
      if !gitlab_socket.empty?
        url = "http+unix://#{CGI::escape(gitlab_socket)}/"
      else
        url = "http://localhost/"
      end
    end
    url
  end

  def http_settings
    @config['http_settings'] ||= {}
  end

  def redis
    @config['redis'] ||= {}
  end

  def redis_namespace
    redis['namespace'] || 'resque:gitlab'
  end

  def log_file
    @config['log_file'] ||= File.join(ROOT_PATH, 'gitlab-shell.log')
  end

  def log_level
    @config['log_level'] ||= 'INFO'
  end

  def audit_usernames
    @config['audit_usernames'] ||= false
  end

  def git_annex_enabled?
    @config['git_annex_enabled'] ||= false
  end

  # Build redis command to write update event in gitlab queue
  def redis_command
    if redis.empty?
      # Default to old method of connecting to redis
      # for users that haven't updated their configuration
      %W(env -i redis-cli)
    else
      redis['database'] ||= 0
      redis['host'] ||= '127.0.0.1'
      redis['port'] ||= '6379'
      if redis.has_key?("socket")
        %W(#{redis['bin']} -s #{redis['socket']} -n #{redis['database']})
      else
        if redis.has_key?("pass")
          %W(#{redis['bin']} -h #{redis['host']} -p #{redis['port']} -n #{redis['database']} -a #{redis['pass']})
        else
          %W(#{redis['bin']} -h #{redis['host']} -p #{redis['port']} -n #{redis['database']})
        end
      end
    end
  end
end
