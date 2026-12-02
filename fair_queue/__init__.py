"""Fair request queue inside the LiteLLM proxy.

See AGREEMENTS.md. Inside the litellm container the package is mounted at
/app/fair_queue and wired from config.yaml:

    general_settings:
      custom_auth: fair_queue.fair_queue_plugin.custom_auth
    litellm_settings:
      callbacks: fair_queue.fair_queue_plugin.proxy_handler_instance
"""
