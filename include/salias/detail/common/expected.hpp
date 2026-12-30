/**
 * @file include/salias/detail/common/expected.hpp
 * @brief C++20 / C++23 统一固定 ABI 的零分配 Expected<T, E> 结果类型。
 * @details 为消除公共头文件与静态库/动态库符号对 C++23 <expected> 的硬依赖，并确保
 *          以 -std=c++23 编译的 libsalias.a/.so 能被 -std=c++20 下游工程通过 #include 直接混链，
 *          本文件提供固定内存布局与平凡性特征的 Expected<T, E> 与 Unexpected<E>。
 *          严禁按语言标准宏切换数据成员或底层类型别名，保证跨标准寄存器返回约定（AAPCS64/SysV）100% 一致。
 */
#pragma once

#include <cstdlib>
#include <exception>
#include <memory>
#include <type_traits>
#include <utility>

#if __cplusplus > 202002L && __has_include(<expected>)
#include <expected>
#endif

namespace salias::detail {

template <class E>
class BadExpectedAccess : public std::exception {
public:
    explicit BadExpectedAccess(E err) noexcept(std::is_nothrow_move_constructible_v<E>)
        : err_(std::move(err)) {}

    const char* what() const noexcept override { return "bad salias::Result access"; }
    E& error() & noexcept { return err_; }
    const E& error() const& noexcept { return err_; }
    E&& error() && noexcept { return std::move(err_); }
    const E&& error() const&& noexcept { return std::move(err_); }

private:
    E err_;
};

template <class E>
[[noreturn, gnu::cold]] inline void throw_bad_expected_access(E err)
#if !defined(__cpp_exceptions)
    noexcept
#endif
{
#if defined(__cpp_exceptions)
    throw BadExpectedAccess<E>(std::move(err));
#else
    (void)err;
    std::abort();
#endif
}

template <class E>
class Unexpected {
public:
    static_assert(!std::is_same_v<E, void>, "Unexpected<void> is ill-formed");

    constexpr Unexpected(const Unexpected&) = default;
    constexpr Unexpected(Unexpected&&) = default;
    constexpr Unexpected& operator=(const Unexpected&) = default;
    constexpr Unexpected& operator=(Unexpected&&) = default;

    template <class Err = E>
    requires (!std::is_same_v<std::remove_cvref_t<Err>, Unexpected> &&
              !std::is_same_v<std::remove_cvref_t<Err>, std::in_place_t> &&
              std::is_constructible_v<E, Err>)
  constexpr explicit Unexpected(Err&& err) noexcept(std::is_nothrow_constructible_v<E, Err>)
      : err_(std::forward<Err>(err)) {}

    template <class... Args>
    requires std::is_constructible_v<E, Args...>
  constexpr explicit Unexpected(std::in_place_t, Args&&... args)
      noexcept(std::is_nothrow_constructible_v<E, Args...>)
      : err_(std::forward<Args>(args)...) {}

    constexpr E& error() & noexcept { return err_; }
    constexpr const E& error() const& noexcept { return err_; }
    constexpr E&& error() && noexcept { return std::move(err_); }
    constexpr const E&& error() const&& noexcept { return std::move(err_); }

    template <class E2>
    friend constexpr bool operator==(const Unexpected& lhs, const Unexpected<E2>& rhs) {
        return lhs.err_ == rhs.error();
    }

private:
    E err_;
};

template <class E>
Unexpected(E) -> Unexpected<E>;

template <class E>
[[nodiscard]] constexpr Unexpected<std::decay_t<E>> unexpected(E&& err)
    noexcept(std::is_nothrow_constructible_v<std::decay_t<E>, E>) {
    return Unexpected<std::decay_t<E>>(std::forward<E>(err));
}

struct ExpectedValTag {
    explicit constexpr ExpectedValTag() = default;
};
struct ExpectedErrTag {
    explicit constexpr ExpectedErrTag() = default;
};

template <class T>
struct IsUnexpected : std::false_type {};
template <class E>
struct IsUnexpected<Unexpected<E>> : std::true_type {};
#if defined(__cpp_lib_expected)
template <class E>
struct IsUnexpected<std::unexpected<E>> : std::true_type {};
#endif

template <class T, class E>
class Expected;

template <class T>
struct IsExpected : std::false_type {};
template <class T, class E>
struct IsExpected<Expected<T, E>> : std::true_type {};

template <class T, class E>
class Expected {
    static_assert(!std::is_reference_v<T>, "Expected<T&, E> is not supported");
    static_assert(!std::is_same_v<E, void>, "Expected<T, void> is ill-formed");

    static constexpr bool kTrivialDtor =
        std::is_trivially_destructible_v<T> && std::is_trivially_destructible_v<E>;
    static constexpr bool kTrivialCopyCtor =
        std::is_trivially_copy_constructible_v<T> && std::is_trivially_copy_constructible_v<E>;
    static constexpr bool kTrivialMoveCtor =
        std::is_trivially_move_constructible_v<T> && std::is_trivially_move_constructible_v<E>;
    static constexpr bool kTrivialCopyAssign =
        kTrivialDtor && kTrivialCopyCtor &&
        std::is_trivially_copy_assignable_v<T> && std::is_trivially_copy_assignable_v<E>;
    static constexpr bool kTrivialMoveAssign =
        kTrivialDtor && kTrivialMoveCtor &&
        std::is_trivially_move_assignable_v<T> && std::is_trivially_move_assignable_v<E>;

    // 跨状态赋值时，至少有一侧必须能无异常地转移所有权。
    static constexpr bool kCanRestore =
        std::is_nothrow_move_constructible_v<T> || std::is_nothrow_move_constructible_v<E>;

    template <class New, class Old, class Arg>
    static constexpr void replace_member(New* target, Old* active, Arg&& arg) {
        if constexpr (std::is_nothrow_constructible_v<New, Arg>) {
            std::destroy_at(active);
            std::construct_at(target, std::forward<Arg>(arg));
        } else if constexpr (std::is_nothrow_move_constructible_v<New>) {
            New temporary(std::forward<Arg>(arg));
            std::destroy_at(active);
            std::construct_at(target, std::move(temporary));
        } else {
            static_assert(std::is_nothrow_move_constructible_v<Old>);
            struct Rollback {
                Old* slot;
                Old saved;
                constexpr ~Rollback() {
                    if (slot) std::construct_at(slot, std::move(saved));
                }
            } guard{active, std::move(*active)};
            std::destroy_at(active);
            std::construct_at(target, std::forward<Arg>(arg));
            guard.slot = nullptr;
        }
    }

    // Result<bool> 必须转换成功值并传播错误。operator bool() 只表示源结果是否成功。
    static constexpr bool kBoolean = std::is_same_v<std::remove_cv_t<T>, bool>;

    template <class U, class G>
    static constexpr bool kConvertsFromExpected =
        std::is_constructible_v<T, Expected<U, G>&> ||
        std::is_constructible_v<T, Expected<U, G>> ||
        std::is_constructible_v<T, const Expected<U, G>&> ||
        std::is_constructible_v<T, const Expected<U, G>> ||
        std::is_convertible_v<Expected<U, G>&, T> ||
        std::is_convertible_v<Expected<U, G>, T> ||
        std::is_convertible_v<const Expected<U, G>&, T> ||
        std::is_convertible_v<const Expected<U, G>, T>;

    union Storage {
        char dummy_;
        T val_;
        E err_;

        constexpr Storage() noexcept : dummy_(0) {}

        template <class... Args>
        constexpr explicit Storage(ExpectedValTag, Args&&... args)
            noexcept(std::is_nothrow_constructible_v<T, Args...>)
            : val_(std::forward<Args>(args)...) {}

        template <class... Args>
        constexpr explicit Storage(ExpectedErrTag, Args&&... args)
            noexcept(std::is_nothrow_constructible_v<E, Args...>)
            : err_(std::forward<Args>(args)...) {}

        constexpr Storage(const Storage&) = default;
        constexpr Storage(Storage&&) = default;
        constexpr Storage& operator=(const Storage&) = default;
        constexpr Storage& operator=(Storage&&) = default;
        constexpr ~Storage() requires kTrivialDtor = default;
        constexpr ~Storage() noexcept {}
    };

public:
    using value_type = T;
    using error_type = E;
    using unexpected_type = Unexpected<E>;

    template <class U>
    using rebind = Expected<U, E>;

    constexpr Expected() noexcept(std::is_nothrow_default_constructible_v<T>)
      requires std::is_default_constructible_v<T>
        : storage_(ExpectedValTag{}), has_val_(true) {}

    constexpr Expected(const Expected&) requires kTrivialCopyCtor = default;
    constexpr Expected(const Expected& other)
        noexcept(std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_copy_constructible_v<E>)
      requires (!kTrivialCopyCtor && std::is_copy_constructible_v<T> && std::is_copy_constructible_v<E>)
        : has_val_(other.has_val_) {
        if (has_val_) {
            std::construct_at(std::addressof(storage_.val_), other.storage_.val_);
        } else {
            std::construct_at(std::addressof(storage_.err_), other.storage_.err_);
        }
    }
    Expected(const Expected&)
      requires (!std::is_copy_constructible_v<T> || !std::is_copy_constructible_v<E>)
    = delete;

    constexpr Expected(Expected&&) requires kTrivialMoveCtor = default;
    constexpr Expected(Expected&& other)
        noexcept(std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_constructible_v<E>)
      requires (!kTrivialMoveCtor && std::is_move_constructible_v<T> && std::is_move_constructible_v<E>)
        : has_val_(other.has_val_) {
        if (has_val_) {
            std::construct_at(std::addressof(storage_.val_), std::move(other.storage_.val_));
        } else {
            std::construct_at(std::addressof(storage_.err_), std::move(other.storage_.err_));
        }
    }
    Expected(Expected&&)
      requires (!std::is_move_constructible_v<T> || !std::is_move_constructible_v<E>)
    = delete;

    template <class U, class G>
    requires (!(std::is_same_v<T, U> && std::is_same_v<E, G>) &&
              (kBoolean || !kConvertsFromExpected<U, G>) &&
              std::is_constructible_v<T, const U&> &&
              std::is_constructible_v<E, const G&>)
  constexpr explicit(!std::is_convertible_v<const U&, T> || !std::is_convertible_v<const G&, E>)
  Expected(const Expected<U, G>& other)
      noexcept(std::is_nothrow_constructible_v<T, const U&> &&
               std::is_nothrow_constructible_v<E, const G&>)
      : has_val_(other.has_value()) {
        if (has_val_) {
            std::construct_at(std::addressof(storage_.val_), *other);
        } else {
            std::construct_at(std::addressof(storage_.err_), other.error());
        }
    }

    template <class U, class G>
    requires (!(std::is_same_v<T, U> && std::is_same_v<E, G>) &&
              (kBoolean || !kConvertsFromExpected<U, G>) &&
              std::is_constructible_v<T, U> &&
              std::is_constructible_v<E, G>)
  constexpr explicit(!std::is_convertible_v<U, T> || !std::is_convertible_v<G, E>)
  Expected(Expected<U, G>&& other)
      noexcept(std::is_nothrow_constructible_v<T, U> &&
               std::is_nothrow_constructible_v<E, G>)
      : has_val_(other.has_value()) {
        if (has_val_) {
            std::construct_at(std::addressof(storage_.val_), std::move(*other));
        } else {
            std::construct_at(std::addressof(storage_.err_), std::move(other).error());
        }
    }

    template <class U = T>
    requires (!std::is_same_v<std::remove_cvref_t<U>, Expected> &&
              !(kBoolean && IsExpected<std::remove_cvref_t<U>>::value) &&
              !std::is_same_v<std::remove_cvref_t<U>, std::in_place_t> &&
              !IsUnexpected<std::remove_cvref_t<U>>::value &&
              std::is_constructible_v<T, U>)
  constexpr explicit(!std::is_convertible_v<U, T>) Expected(U&& v)
      noexcept(std::is_nothrow_constructible_v<T, U>)
      : storage_(ExpectedValTag{}, std::forward<U>(v)), has_val_(true) {}

    template <class... Args>
    requires std::is_constructible_v<T, Args...>
  constexpr explicit Expected(std::in_place_t, Args&&... args)
      noexcept(std::is_nothrow_constructible_v<T, Args...>)
      : storage_(ExpectedValTag{}, std::forward<Args>(args)...), has_val_(true) {}

    template <class G>
    requires std::is_constructible_v<E, const G&>
  constexpr explicit(!std::is_convertible_v<const G&, E>) Expected(const Unexpected<G>& u)
      noexcept(std::is_nothrow_constructible_v<E, const G&>)
      : storage_(ExpectedErrTag{}, u.error()), has_val_(false) {}

    template <class G>
    requires std::is_constructible_v<E, G>
  constexpr explicit(!std::is_convertible_v<G, E>) Expected(Unexpected<G>&& u)
      noexcept(std::is_nothrow_constructible_v<E, G>)
      : storage_(ExpectedErrTag{}, std::move(u).error()), has_val_(false) {}

#if defined(__cpp_lib_expected)
    template <class G>
    requires std::is_constructible_v<E, const G&>
  constexpr explicit(!std::is_convertible_v<const G&, E>) Expected(const std::unexpected<G>& u)
      noexcept(std::is_nothrow_constructible_v<E, const G&>)
      : storage_(ExpectedErrTag{}, u.error()), has_val_(false) {}

    template <class G>
    requires std::is_constructible_v<E, G>
  constexpr explicit(!std::is_convertible_v<G, E>) Expected(std::unexpected<G>&& u)
      noexcept(std::is_nothrow_constructible_v<E, G>)
      : storage_(ExpectedErrTag{}, std::move(u).error()), has_val_(false) {}
#endif

    constexpr ~Expected() requires kTrivialDtor = default;
    constexpr ~Expected() noexcept { destroy(); }

    constexpr Expected& operator=(const Expected&) requires kTrivialCopyAssign = default;
    constexpr Expected& operator=(const Expected& other)
        noexcept(std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_copy_assignable_v<T> &&
                 std::is_nothrow_copy_constructible_v<E> && std::is_nothrow_copy_assignable_v<E>)
      requires (kCanRestore && !kTrivialCopyAssign && std::is_copy_constructible_v<T> && std::is_copy_assignable_v<T> &&
                std::is_copy_constructible_v<E> && std::is_copy_assignable_v<E>)
    {
        if (this == &other) return *this;
        if (has_val_ && other.has_val_) {
            storage_.val_ = other.storage_.val_;
        } else if (!has_val_ && !other.has_val_) {
            storage_.err_ = other.storage_.err_;
        } else if (other.has_val_) {
            replace_member(std::addressof(storage_.val_), std::addressof(storage_.err_),
                           other.storage_.val_);
            has_val_ = true;
        } else {
            replace_member(std::addressof(storage_.err_), std::addressof(storage_.val_),
                           other.storage_.err_);
            has_val_ = false;
        }
        return *this;
    }
    Expected& operator=(const Expected&)
      requires (!std::is_copy_constructible_v<T> || !std::is_copy_assignable_v<T> ||
                !std::is_copy_constructible_v<E> || !std::is_copy_assignable_v<E>)
    = delete;

    constexpr Expected& operator=(Expected&&) requires kTrivialMoveAssign = default;
    constexpr Expected& operator=(Expected&& other)
        noexcept(std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_assignable_v<T> &&
                 std::is_nothrow_move_constructible_v<E> && std::is_nothrow_move_assignable_v<E>)
      requires (kCanRestore && !kTrivialMoveAssign && std::is_move_constructible_v<T> && std::is_move_assignable_v<T> &&
                std::is_move_constructible_v<E> && std::is_move_assignable_v<E>)
    {
        if (this == &other) return *this;
        if (has_val_ && other.has_val_) {
            storage_.val_ = std::move(other.storage_.val_);
        } else if (!has_val_ && !other.has_val_) {
            storage_.err_ = std::move(other.storage_.err_);
        } else if (other.has_val_) {
            replace_member(std::addressof(storage_.val_), std::addressof(storage_.err_),
                           std::move(other.storage_.val_));
            has_val_ = true;
        } else {
            replace_member(std::addressof(storage_.err_), std::addressof(storage_.val_),
                           std::move(other.storage_.err_));
            has_val_ = false;
        }
        return *this;
    }
    Expected& operator=(Expected&&)
      requires (!std::is_move_constructible_v<T> || !std::is_move_assignable_v<T> ||
                !std::is_move_constructible_v<E> || !std::is_move_assignable_v<E>)
    = delete;

    template <class U = T>
    requires (!std::is_same_v<std::remove_cvref_t<U>, Expected> &&
              !IsUnexpected<std::remove_cvref_t<U>>::value &&
              std::is_constructible_v<T, U> && std::is_assignable_v<T&, U> &&
              (kCanRestore || std::is_nothrow_constructible_v<T, U>))
  constexpr Expected& operator=(U&& v)
      noexcept(std::is_nothrow_constructible_v<T, U> && std::is_nothrow_assignable_v<T&, U>) {
        if (has_val_) {
            storage_.val_ = std::forward<U>(v);
        } else {
            replace_member(std::addressof(storage_.val_), std::addressof(storage_.err_),
                           std::forward<U>(v));
            has_val_ = true;
        }
        return *this;
    }

    template <class G>
    requires (std::is_constructible_v<E, const G&> && std::is_assignable_v<E&, const G&> &&
              (kCanRestore || std::is_nothrow_constructible_v<E, const G&>))
  constexpr Expected& operator=(const Unexpected<G>& u)
      noexcept(std::is_nothrow_constructible_v<E, const G&> && std::is_nothrow_assignable_v<E&, const G&>) {
        assign_err(u.error());
        return *this;
    }

    template <class G>
    requires (std::is_constructible_v<E, G> && std::is_assignable_v<E&, G> &&
              (kCanRestore || std::is_nothrow_constructible_v<E, G>))
  constexpr Expected& operator=(Unexpected<G>&& u)
      noexcept(std::is_nothrow_constructible_v<E, G> && std::is_nothrow_assignable_v<E&, G>) {
        assign_err(std::move(u).error());
        return *this;
    }

#if defined(__cpp_lib_expected)
    template <class G>
    requires (std::is_constructible_v<E, const G&> && std::is_assignable_v<E&, const G&> &&
              (kCanRestore || std::is_nothrow_constructible_v<E, const G&>))
  constexpr Expected& operator=(const std::unexpected<G>& u)
      noexcept(std::is_nothrow_constructible_v<E, const G&> && std::is_nothrow_assignable_v<E&, const G&>) {
        assign_err(u.error());
        return *this;
    }

    template <class G>
    requires (std::is_constructible_v<E, G> && std::is_assignable_v<E&, G> &&
              (kCanRestore || std::is_nothrow_constructible_v<E, G>))
  constexpr Expected& operator=(std::unexpected<G>&& u)
      noexcept(std::is_nothrow_constructible_v<E, G> && std::is_nothrow_assignable_v<E&, G>) {
        assign_err(std::move(u).error());
        return *this;
    }
#endif

    template <class... Args>
    requires std::is_nothrow_constructible_v<T, Args...>
  constexpr T& emplace(Args&&... args) noexcept {
        destroy();
        std::construct_at(std::addressof(storage_.val_), std::forward<Args>(args)...);
        has_val_ = true;
        return storage_.val_;
    }

    constexpr const T* operator->() const noexcept { return std::addressof(storage_.val_); }
    constexpr T* operator->() noexcept { return std::addressof(storage_.val_); }

    constexpr const T& operator*() const& noexcept { return storage_.val_; }
    constexpr T& operator*() & noexcept { return storage_.val_; }
    constexpr const T&& operator*() const&& noexcept { return std::move(storage_.val_); }
    constexpr T&& operator*() && noexcept { return std::move(storage_.val_); }

    constexpr explicit operator bool() const noexcept { return has_val_; }
    constexpr bool has_value() const noexcept { return has_val_; }

    constexpr const T& value() const& {
        if (!has_val_) throw_bad_expected_access(storage_.err_);
        return storage_.val_;
    }
    constexpr T& value() & {
        if (!has_val_) throw_bad_expected_access(storage_.err_);
        return storage_.val_;
    }
    constexpr const T&& value() const&& {
        if (!has_val_) throw_bad_expected_access(storage_.err_);
        return std::move(storage_.val_);
    }
    constexpr T&& value() && {
        if (!has_val_) throw_bad_expected_access(std::move(storage_.err_));
        return std::move(storage_.val_);
    }

    constexpr const E& error() const& noexcept { return storage_.err_; }
    constexpr E& error() & noexcept { return storage_.err_; }
    constexpr const E&& error() const&& noexcept { return std::move(storage_.err_); }
    constexpr E&& error() && noexcept { return std::move(storage_.err_); }

    template <class U>
    constexpr T value_or(U&& default_value) const& {
        return has_val_ ? storage_.val_ : static_cast<T>(std::forward<U>(default_value));
    }
    template <class U>
    constexpr T value_or(U&& default_value) && {
        return has_val_ ? std::move(storage_.val_) : static_cast<T>(std::forward<U>(default_value));
    }

    template <class T2, class E2>
    requires (!std::is_void_v<T2>)
  friend constexpr bool operator==(const Expected& lhs, const Expected<T2, E2>& rhs) {
        if (lhs.has_val_ != rhs.has_value()) return false;
        return lhs.has_val_ ? (lhs.storage_.val_ == *rhs) : (lhs.storage_.err_ == rhs.error());
    }

    template <class T2>
    requires (!IsUnexpected<T2>::value && !IsExpected<std::remove_cvref_t<T2>>::value)
  friend constexpr bool operator==(const Expected& lhs, const T2& rhs) {
        return lhs.has_val_ && static_cast<bool>(lhs.storage_.val_ == rhs);
    }

    template <class E2>
    friend constexpr bool operator==(const Expected& lhs, const Unexpected<E2>& rhs) {
        return !lhs.has_val_ && static_cast<bool>(lhs.storage_.err_ == rhs.error());
    }

private:
    constexpr void destroy() noexcept {
        if constexpr (!kTrivialDtor) {
            if (has_val_) {
                std::destroy_at(std::addressof(storage_.val_));
            } else {
                std::destroy_at(std::addressof(storage_.err_));
            }
        }
    }

    template <class Err>
    constexpr void assign_err(Err&& e) {
        if (!has_val_) {
            storage_.err_ = std::forward<Err>(e);
        } else {
            replace_member(std::addressof(storage_.err_), std::addressof(storage_.val_),
                           std::forward<Err>(e));
            has_val_ = false;
        }
    }

    Storage storage_;
    bool has_val_;
};

template <class E>
class Expected<void, E> {
    static_assert(!std::is_same_v<E, void>, "Expected<void, void> is ill-formed");

    static constexpr bool kTrivialDtor = std::is_trivially_destructible_v<E>;
    static constexpr bool kTrivialCopyCtor = std::is_trivially_copy_constructible_v<E>;
    static constexpr bool kTrivialMoveCtor = std::is_trivially_move_constructible_v<E>;
    static constexpr bool kTrivialCopyAssign =
        kTrivialDtor && kTrivialCopyCtor && std::is_trivially_copy_assignable_v<E>;
    static constexpr bool kTrivialMoveAssign =
        kTrivialDtor && kTrivialMoveCtor && std::is_trivially_move_assignable_v<E>;

    union Storage {
        char dummy_;
        E err_;

        constexpr Storage() noexcept : dummy_(0) {}

        template <class... Args>
        constexpr explicit Storage(ExpectedErrTag, Args&&... args)
            noexcept(std::is_nothrow_constructible_v<E, Args...>)
            : err_(std::forward<Args>(args)...) {}

        constexpr Storage(const Storage&) = default;
        constexpr Storage(Storage&&) = default;
        constexpr Storage& operator=(const Storage&) = default;
        constexpr Storage& operator=(Storage&&) = default;
        constexpr ~Storage() requires kTrivialDtor = default;
        constexpr ~Storage() noexcept {}
    };

public:
    using value_type = void;
    using error_type = E;
    using unexpected_type = Unexpected<E>;

    template <class U>
    using rebind = Expected<U, E>;

    constexpr Expected() noexcept : storage_(), has_val_(true) {}
    constexpr explicit Expected(std::in_place_t) noexcept : storage_(), has_val_(true) {}

    constexpr Expected(const Expected&) requires kTrivialCopyCtor = default;
    constexpr Expected(const Expected& other) noexcept(std::is_nothrow_copy_constructible_v<E>)
      requires (!kTrivialCopyCtor && std::is_copy_constructible_v<E>)
        : has_val_(other.has_val_) {
        if (!has_val_) {
            std::construct_at(std::addressof(storage_.err_), other.storage_.err_);
        }
    }

    constexpr Expected(Expected&&) requires kTrivialMoveCtor = default;
    constexpr Expected(Expected&& other) noexcept(std::is_nothrow_move_constructible_v<E>)
      requires (!kTrivialMoveCtor && std::is_move_constructible_v<E>)
        : has_val_(other.has_val_) {
        if (!has_val_) {
            std::construct_at(std::addressof(storage_.err_), std::move(other.storage_.err_));
        }
    }

    template <class G>
    requires std::is_constructible_v<E, const G&>
  constexpr explicit(!std::is_convertible_v<const G&, E>) Expected(const Unexpected<G>& u)
      noexcept(std::is_nothrow_constructible_v<E, const G&>)
      : storage_(ExpectedErrTag{}, u.error()), has_val_(false) {}

    template <class G>
    requires std::is_constructible_v<E, G>
  constexpr explicit(!std::is_convertible_v<G, E>) Expected(Unexpected<G>&& u)
      noexcept(std::is_nothrow_constructible_v<E, G>)
      : storage_(ExpectedErrTag{}, std::move(u).error()), has_val_(false) {}

#if defined(__cpp_lib_expected)
    template <class G>
    requires std::is_constructible_v<E, const G&>
  constexpr explicit(!std::is_convertible_v<const G&, E>) Expected(const std::unexpected<G>& u)
      noexcept(std::is_nothrow_constructible_v<E, const G&>)
      : storage_(ExpectedErrTag{}, u.error()), has_val_(false) {}

    template <class G>
    requires std::is_constructible_v<E, G>
  constexpr explicit(!std::is_convertible_v<G, E>) Expected(std::unexpected<G>&& u)
      noexcept(std::is_nothrow_constructible_v<E, G>)
      : storage_(ExpectedErrTag{}, std::move(u).error()), has_val_(false) {}
#endif

    constexpr ~Expected() requires kTrivialDtor = default;
    constexpr ~Expected() noexcept { destroy(); }

    constexpr Expected& operator=(const Expected&) requires kTrivialCopyAssign = default;
    constexpr Expected& operator=(const Expected& other)
        noexcept(std::is_nothrow_copy_constructible_v<E> && std::is_nothrow_copy_assignable_v<E>)
      requires (!kTrivialCopyAssign && std::is_copy_constructible_v<E> && std::is_copy_assignable_v<E>)
    {
        if (this == &other) return *this;
        if (!has_val_ && !other.has_val_) {
            storage_.err_ = other.storage_.err_;
        } else if (other.has_val_) {
            destroy();
            has_val_ = true;
        } else {
            std::construct_at(std::addressof(storage_.err_), other.storage_.err_);
            has_val_ = false;
        }
        return *this;
    }

    constexpr Expected& operator=(Expected&&) requires kTrivialMoveAssign = default;
    constexpr Expected& operator=(Expected&& other)
        noexcept(std::is_nothrow_move_constructible_v<E> && std::is_nothrow_move_assignable_v<E>)
      requires (!kTrivialMoveAssign && std::is_move_constructible_v<E> && std::is_move_assignable_v<E>)
    {
        if (this == &other) return *this;
        if (!has_val_ && !other.has_val_) {
            storage_.err_ = std::move(other.storage_.err_);
        } else if (other.has_val_) {
            destroy();
            has_val_ = true;
        } else {
            std::construct_at(std::addressof(storage_.err_), std::move(other.storage_.err_));
            has_val_ = false;
        }
        return *this;
    }

    template <class G>
    requires (std::is_constructible_v<E, const G&> && std::is_assignable_v<E&, const G&>)
  constexpr Expected& operator=(const Unexpected<G>& u)
      noexcept(std::is_nothrow_constructible_v<E, const G&> && std::is_nothrow_assignable_v<E&, const G&>) {
        assign_err(u.error());
        return *this;
    }

    template <class G>
    requires (std::is_constructible_v<E, G> && std::is_assignable_v<E&, G>)
  constexpr Expected& operator=(Unexpected<G>&& u)
      noexcept(std::is_nothrow_constructible_v<E, G> && std::is_nothrow_assignable_v<E&, G>) {
        assign_err(std::move(u).error());
        return *this;
    }

#if defined(__cpp_lib_expected)
    template <class G>
    requires (std::is_constructible_v<E, const G&> && std::is_assignable_v<E&, const G&>)
  constexpr Expected& operator=(const std::unexpected<G>& u)
      noexcept(std::is_nothrow_constructible_v<E, const G&> && std::is_nothrow_assignable_v<E&, const G&>) {
        assign_err(u.error());
        return *this;
    }

    template <class G>
    requires (std::is_constructible_v<E, G> && std::is_assignable_v<E&, G>)
  constexpr Expected& operator=(std::unexpected<G>&& u)
      noexcept(std::is_nothrow_constructible_v<E, G> && std::is_nothrow_assignable_v<E&, G>) {
        assign_err(std::move(u).error());
        return *this;
    }
#endif

    constexpr void emplace() noexcept {
        destroy();
        has_val_ = true;
    }

    constexpr void operator*() const noexcept {}
    constexpr explicit operator bool() const noexcept { return has_val_; }
    constexpr bool has_value() const noexcept { return has_val_; }

    constexpr void value() const {
        if (!has_val_) throw_bad_expected_access(storage_.err_);
    }

    constexpr const E& error() const& noexcept { return storage_.err_; }
    constexpr E& error() & noexcept { return storage_.err_; }
    constexpr const E&& error() const&& noexcept { return std::move(storage_.err_); }
    constexpr E&& error() && noexcept { return std::move(storage_.err_); }

    template <class E2>
    friend constexpr bool operator==(const Expected& lhs, const Expected<void, E2>& rhs) {
        if (lhs.has_val_ != rhs.has_value()) return false;
        return lhs.has_val_ || static_cast<bool>(lhs.storage_.err_ == rhs.error());
    }

    template <class E2>
    friend constexpr bool operator==(const Expected& lhs, const Unexpected<E2>& rhs) {
        return !lhs.has_val_ && static_cast<bool>(lhs.storage_.err_ == rhs.error());
    }

private:
    constexpr void destroy() noexcept {
        if constexpr (!kTrivialDtor) {
            if (!has_val_) {
                std::destroy_at(std::addressof(storage_.err_));
            }
        }
    }

    template <class Err>
    constexpr void assign_err(Err&& e) {
        if (!has_val_) {
            storage_.err_ = std::forward<Err>(e);
        } else {
            std::construct_at(std::addressof(storage_.err_), std::forward<Err>(e));
            has_val_ = false;
        }
    }

    Storage storage_;
    bool has_val_;
};

static_assert(std::is_trivially_copyable_v<Expected<int, int>>);
static_assert(std::is_trivially_copyable_v<Expected<void, int>>);

}  // namespace salias::detail
