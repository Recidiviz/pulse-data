# ------------------------------------------------
# WAF ModSec Security Rules
# ------------------------------------------------

locals {
  # ------------------------------------------------
  # Default WAF Rules
  # ------------------------------------------------

  # There must always be a default rule (rule with priority 2147483647 and match "*")
  # per Terraform documentation: https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/compute_security_policy
  # It denies, so a request that no rule above allows is blocked (fail secure).
  default_rules = {
    description    = "Default DENY rule: block requests that no rule above allows"
    action         = "deny(403)"
    priority       = "2147483647"
    versioned_expr = "SRC_IPS_V1"
    src_ip_ranges  = ["*"]
  }

  # ------------------------------------------------
  # Hostnames served behind this policy
  # ------------------------------------------------

  # The hostnames each load balancer that uses this policy serves. The load
  # balancers read their managed certificate domains from this map, so a
  # hostname added to a load balancer is allowed through the policy too.
  waf_load_balancer_domains = {
    admin_panel      = local.is_production ? ["admin-panel-prod.recidiviz.org"] : ["admin-panel-staging.recidiviz.org"]
    identity_service = [local.identity_service_domain]
    public_pathways  = local.is_production ? ["pathways-app.recidiviz.org"] : ["pathways-app-staging.recidiviz.org"]
    unified_product  = local.is_production ? ["app-prod.recidiviz.org", "app.recidiviz.org"] : ["app-staging.recidiviz.org"]
  }

  # Matches a Host header naming one of those hostnames, with an optional :443.
  # Cloud Armor rejects capture groups, so both groups are non-capturing.
  # Dots are written as [.] so the regex needs no escaping inside the rule
  # expression's string literal.
  waf_allowed_host_regex = format(
    "^(?:%s)(?::443)?$",
    join("|", [for domain in flatten(values(local.waf_load_balancer_domains)) : replace(domain, ".", "[.]")])
  )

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


}

# Default WAF policy
resource "google_compute_security_policy" "recidiviz-waf-policy" {
  project = var.project_id
  name    = "${var.project_id}-waf"

  # ----------------------------------------------
  # Default Deny Rule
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

  # ----------------------------------------------
  # Allow our own hostnames
  # ----------------------------------------------
  # Runs after every deny rule above, so WAF and IP blocks still apply. Requests
  # for any other Host (for example a load balancer's bare IP) fall through to
  # the default deny rule.
  rule {
    description = "Allow requests for the hostnames our load balancers serve"
    action      = "allow"
    priority    = "2000"
    match {
      expr {
        expression = "request.headers['host'].lower().matches('${local.waf_allowed_host_regex}')"
      }
    }
  }
}
