# This is a terraform module, don't define variables here. They are passed from root module (check README.md)

variable "project_name" {
  description = "Project name (kebab-case). Used as the first segment of the secret name."
  type        = string
}

variable "environment" {
  description = "Environment (e.g. staging, production). Used as the second segment of the secret name."
  type        = string
}

variable "name" {
  description = "Logical name of the secret (kebab-case). Final secret name will be: <project>/<env>/<name>"
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]*[a-z0-9]$", var.name))
    error_message = "name must be kebab-case (lowercase letters, digits and dashes)."
  }
}

variable "description" {
  description = "Human-readable description of what the secret contains."
  type        = string
  default     = ""
}

variable "recovery_window_in_days" {
  description = "Days before AWS permanently deletes the secret after deletion. 0 disables recovery (immediate delete). 7-30 otherwise."
  type        = number
  default     = 30

  validation {
    condition     = var.recovery_window_in_days == 0 || (var.recovery_window_in_days >= 7 && var.recovery_window_in_days <= 30)
    error_message = "recovery_window_in_days must be 0 (immediate delete) or between 7 and 30."
  }
}

variable "tags" {
  description = "Additional tags applied to the secret."
  type        = map(string)
  default     = {}
}