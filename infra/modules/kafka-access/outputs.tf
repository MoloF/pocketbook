output "passwords" {
  description = "Password of every user by its name, which its service signs in with."
  value       = { for user, password in random_password.user : user => password.result }
  sensitive   = true
}
