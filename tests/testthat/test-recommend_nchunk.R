context("test-recommend_nchunk")

test_that("testing df_ram_size", {
  expect_true(is.numeric(df_ram_size()))
  
  expect_true(!is.na(df_ram_size()))
  expect_true(!is.null(df_ram_size()))
  expect_true(!is.nan(df_ram_size()))
  expect_true(is.finite(df_ram_size()))
})
  
test_that("testing df_ram_size; guards #213", {
  # TODO tests
  expect_true(df_ram_size() >= 1)
})


test_that("chunk recommendations account for shared column storage", {
  values <- as.double(seq_len(10000)) + 0
  shared <- data.frame(a = values, b = values)
  separate <- data.frame(a = values, b = values + 0)

  expect_lt(
    recommend_nchunks(shared, minchunks = 1, ram_size = 1e-5),
    recommend_nchunks(separate, minchunks = 1, ram_size = 1e-5)
  )
  expect_equal(recommend_nchunks(shared, minchunks = 3, ram_size = 16), 3)
})
