/// Whether `id` is one the platform minted: a hyphenated UUID.
pub fn is_minted(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.hyphenated().to_string() == id)
}
