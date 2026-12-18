# ------------------------------------------------
# WAF ModSec Security Rules
# ------------------------------------------------

locals {
  # ------------------------------------------------
  # Default WAF Rules
  # ------------------------------------------------

  default_rules = {
    # There must always be a default rule (rule with priority 2147483647 and match "*")
    # per Terraform documentation: https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/compute_security_policy
    description    = "Default ALLOW rules to allow HTTP traffic"
    action         = "allow"
    priority       = "2147483647"
    versioned_expr = "SRC_IPS_V1"
    src_ip_ranges  = ["*"]
    description    = "Default ALLOW rules to allow HTTP traffic"
  }

  # ------------------------------------------------
  # OWASP Top 10 WAF Rules
  # ------------------------------------------------
  owasp_rules = {
    description = "WAF rules that can be used to detect malicious traffic that matches OWASP Top 10 style attacks"
    default = [
      {
        action      = "deny(403)"
        priority    = "1000"
        expression  = "evaluatePreconfiguredWaf('sqli-v33-stable', {'sensitivity': 1, 'opt_out_rule_ids': ['owasp-crs-v030301-id942432-sqli', 'owasp-crs-v030301-id942100-sqli']})"
        description = "SQL Injection"
      },
      {
        action      = "deny(403)"
        priority    = "1001"
        expression  = "evaluatePreconfiguredWaf('xss-v33-stable', {'sensitivity': 1, 'opt_out_rule_ids': ['owasp-crs-v030301-id941120-xss']})"
        description = "Cross-site scripting"
      },
      {
        action      = "deny(403)"
        priority    = "1002"
        expression  = "evaluatePreconfiguredWaf('lfi-v33-stable', {'sensitivity': 1})"
        description = "Local file inclusion"
      },
      {
        action      = "deny(403)"
        priority    = "1003"
        expression  = "evaluatePreconfiguredWaf('rfi-v33-stable', {'sensitivity': 1})"
        description = "Remote file inclusion"
      },
      {
        action      = "deny(403)"
        priority    = "1004"
        expression  = "evaluatePreconfiguredWaf('rce-v33-stable', {'sensitivity': 1, 'opt_out_rule_ids': ['owasp-crs-v030301-id932200-rce', 'owasp-crs-v030301-id932110-rce']})"
        description = "Remote code execution"
      },
      {
        action      = "deny(403)"
        priority    = "1005"
        expression  = "evaluatePreconfiguredWaf('methodenforcement-v33-stable', {'sensitivity': 1, 'opt_out_rule_ids': ['owasp-crs-v030301-id911100-methodenforcement']})"
        description = "Method enforcement"
      },
      {
        action      = "deny(403)"
        priority    = "1006"
        expression  = "evaluatePreconfiguredWaf('scannerdetection-v33-stable', {'sensitivity': 1})"
        description = "Scanner detection"
      },
      {
        action      = "deny(403)"
        priority    = "1007"
        expression  = "evaluatePreconfiguredWaf('protocolattack-v33-stable', {'sensitivity': 1, 'opt_out_rule_ids': ['owasp-crs-v030301-id921170-protocolattack', 'owasp-crs-v030301-id921150-protocolattack', 'owasp-crs-v030301-id921120-protocolattack']})"
        description = "Protocol attack"
      },
      {
        action      = "deny(403)"
        priority    = "1008"
        expression  = "evaluatePreconfiguredWaf('php-v33-stable', {'sensitivity': 1})"
        description = "PHP injection attack"
      },
      {
        action      = "deny(403)"
        priority    = "1009"
        expression  = "evaluatePreconfiguredWaf('sessionfixation-v33-stable', {'sensitivity': 1})"
        description = "Session fixation attack"
      },
      {
        action      = "deny(403)"
        priority    = "1010"
        expression  = "evaluatePreconfiguredWaf('java-v33-stable', {'sensitivity': 1})"
        description = "Java attack"
      },
      {
        action      = "deny(403)"
        priority    = "1011"
        expression  = "evaluatePreconfiguredWaf('nodejs-v33-stable', {'sensitivity': 1})"
        description = "NodeJS attack"
      },
      {
        action      = "deny(403)"
        priority    = "1012"
        expression  = "evaluatePreconfiguredWaf('cve-canary', {'sensitivity': 1})"
        description = "Newly discovered vulnerabilities"
      }
    ]
  }

  # ------------------------------------------------
  # Hosting-provider ASNs
  # ------------------------------------------------
  # Rented-server networks that send scanner traffic and no known user
  # traffic. Hetzner (24940) is left out because an uptime monitor we use runs
  # there.
  vps_hosting_asns = [
    51167,  # Contabo GmbH
    40021,  # Contabo Inc.
    16276,  # OVH
    12876,  # Scaleway
    63949,  # Akamai Connected Cloud (Linode)
    14061,  # DigitalOcean
    20473,  # Vultr
    9009,   # M247, which also hosts commercial VPN exits
    397423, # Tier.Net
  ]

  # The rules language reference caps an expression at five subexpressions,
  # so each ASN rule matches at most five ASNs.
  vps_hosting_asn_chunks = chunklist(local.vps_hosting_asns, 5)

  # The public Pathways dashboards are meant to be readable from anywhere.
  public_pathways_host_regex = "^pathways-app(-staging)?[.]recidiviz[.]org$"
}

# Default WAF policy
resource "google_compute_security_policy" "recidiviz-waf-policy" {
  project = var.project_id
  name    = "${var.project_id}-waf"

  # ----------------------------------------------
  # Default Allow Rule
  # ----------------------------------------------
  rule {
    action   = local.default_rules.action
    priority = local.default_rules.priority
    match {
      versioned_expr = local.default_rules.versioned_expr
      config {
        src_ip_ranges = local.default_rules.src_ip_ranges
      }
    }
    description = local.default_rules.description
  }

  advanced_options_config {
    json_parsing = "STANDARD"
    log_level    = "VERBOSE"
  }

  # ----------------------------------------------
  # OWASP Top 10 Rules
  # ----------------------------------------------
  dynamic "rule" {
    for_each = local.owasp_rules.default
    content {
      action      = rule.value.action
      priority    = rule.value.priority
      description = rule.value.description
      preview     = false
      match {
        expr {
          expression = rule.value.expression
        }
      }
    }
  }

  # ----------------------------------------------
  # Exceptional URLs
  # ----------------------------------------------
  rule {
    description = "Allow all traffic to the workflows configuration endpoint, which keeps triggering false positives"
    action      = "allow"
    priority    = "900"
    match {
      expr {
        expression = "request.path.matches(\"^/admin/workflows/[a-zA-Z0-9_]+/opportunities/[a-zA-Z0-9_]+/configurations(?:/.*)?$\")"
      }
    }
  }

  rule {
    description = "Allow all traffic to the outliers configuration endpoint, which keeps triggering false positives"
    action      = "allow"
    priority    = "901"
    match {
      expr {
        expression = "request.path.matches(\"^/admin/outliers/[a-zA-Z_]+/configurations(?:/.*)?$\")"
      }
    }
  }

  rule {
    description = "Allow all traffic to the roster upload endpoint, which has triggered false positives"
    action      = "allow"
    priority    = "902"
    match {
      expr {
        expression = "request.path.matches(\"^/auth/users(?:/.*)?$\")"
      }
    }
  }

  rule {
    description = "Allow MCP/ATG early discharge callback, which sends XML bodies that trigger OWASP false positives"
    action      = "allow"
    priority    = "903"
    match {
      expr {
        expression = "request.path.matches(\"^/workflows/webhook/mcp_us_ia_early_discharge_status$\")"
      }
    }
  }

  rule {
    description = "Allow Home Contact Route Planner to send parantheses via the email_user route which is currently triggering OWASP false positives"
    action      = "allow"
    priority    = "904"
    match {
      expr {
        expression = "request.path.matches(\"^/workflows/external_request/US_(?:ID|TX)/email_user$\") && (request.body.contains('(') || request.body.contains(')'))"
      }
    }
  }

  # ----------------------------------------------
  # Origin rules (preview)
  # ----------------------------------------------
  # These run in preview, so Cloud Armor logs a match in previewSecurityPolicy
  # and enforces nothing. Their priorities sit above the 900-range allow rules,
  # because an allow match ends evaluation and would hide those requests from
  # the preview log.
  rule {
    description = "Preview: deny requests from outside the US, except to public Pathways"
    action      = "deny(403)"
    priority    = "800"
    preview     = true
    match {
      expr {
        expression = "origin.region_code != 'US' && !request.headers['host'].matches('${local.public_pathways_host_regex}')"
      }
    }
  }

  dynamic "rule" {
    for_each = local.vps_hosting_asn_chunks
    content {
      description = "Preview: deny requests from hosting-provider ASNs (group ${rule.key + 1})"
      action      = "deny(403)"
      priority    = tostring(810 + rule.key)
      preview     = true
      match {
        expr {
          expression = join(" || ", [for asn in rule.value : "origin.asn == ${asn}"])
        }
      }
    }
  }

  # ----------------------------------------------
  # Static hosts to block
  # ----------------------------------------------
  rule {
    action   = "deny(403)"
    priority = "1100"
    match {
      versioned_expr = "SRC_IPS_V1"
      config {
        src_ip_ranges = ["205.169.39.63/32", "62.169.31.201/32"]
      }
    }
    description = "Deny access to specific IPs"
  }
}
