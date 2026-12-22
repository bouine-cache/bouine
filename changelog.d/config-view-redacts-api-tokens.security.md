`GET /v1/config` returned the extra Cloudflare API tokens
(`cloudflare.api_tokens`) in clear, and the dashboard config page
printed the whole configuration file, admin token and CDN API tokens
included, whenever they were set in the file. Both surfaces now show a
copy of the configuration with every secret emptied.
