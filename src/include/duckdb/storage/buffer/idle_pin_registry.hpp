//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/buffer/idle_pin_registry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {

//! An idle pin is a pin on buffer memory that its owner keeps while nothing uses the memory.
//! IdlePinRelease decides when owners release their idle pins.
enum class IdlePinRelease : uint8_t {
	//! Idle pins are kept.
	NEVER,
	//! A pin is released as soon as it is idle.
	WHEN_IDLE
};

//! The IdlePinRegistry of a buffer pool tells the owners of idle pins when to release them.
class IdlePinRegistry {
public:
	IdlePinRelease GetRelease() const {
		return release.load(std::memory_order_relaxed);
	}
	void SetRelease(IdlePinRelease release_p) {
		release = release_p;
	}

private:
	atomic<IdlePinRelease> release {IdlePinRelease::NEVER};
};

} // namespace duckdb
