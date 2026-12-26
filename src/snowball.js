/*!
Copyright (c) 2001, Dr Martin Porter
Copyright (c) 2004,2005, Richard Boulton
Copyright (c) 2013, Yoshiki Shibukawa
Copyright (c) 2006,2007,2009,2010,2011,2014-2019, Olly Betts
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions
are met:

  1. Redistributions of source code must retain the above copyright notice,
     this list of conditions and the following disclaimer.
  2. Redistributions in binary form must reproduce the above copyright notice,
     this list of conditions and the following disclaimer in the documentation
     and/or other materials provided with the distribution.
  3. Neither the name of the Snowball project nor the names of its contributors
     may be used to endorse or promote products derived from this software
     without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR
ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
*/
// Generated from https://snowballstem.org/dist/jsstemmer-2.2.0.tar.gz by scripts/text-data.mjs.
const BaseStemmer = function () {
  this.setCurrent = function (value) {
    this.current = value
    this.cursor = 0
    this.limit = this.current.length
    this.limit_backward = 0
    this.bra = this.cursor
    this.ket = this.limit
  }
  this.getCurrent = function () {
    return this.current
  }
  this.copy_from = function (other) {
    this.current = other.current
    this.cursor = other.cursor
    this.limit = other.limit
    this.limit_backward = other.limit_backward
    this.bra = other.bra
    this.ket = other.ket
  }
  this.in_grouping = function (s, min, max) {
    if (this.cursor >= this.limit) return false
    var ch = this.current.charCodeAt(this.cursor)
    if (ch > max || ch < min) return false
    ch -= min
    if ((s[ch >>> 3] & (1 << (ch & 7))) == 0) return false
    this.cursor++
    return true
  }
  this.in_grouping_b = function (s, min, max) {
    if (this.cursor <= this.limit_backward) return false
    var ch = this.current.charCodeAt(this.cursor - 1)
    if (ch > max || ch < min) return false
    ch -= min
    if ((s[ch >>> 3] & (1 << (ch & 7))) == 0) return false
    this.cursor--
    return true
  }
  this.out_grouping = function (s, min, max) {
    if (this.cursor >= this.limit) return false
    var ch = this.current.charCodeAt(this.cursor)
    if (ch > max || ch < min) {
      this.cursor++
      return true
    }
    ch -= min
    if ((s[ch >>> 3] & (1 << (ch & 7))) == 0) {
      this.cursor++
      return true
    }
    return false
  }
  this.out_grouping_b = function (s, min, max) {
    if (this.cursor <= this.limit_backward) return false
    var ch = this.current.charCodeAt(this.cursor - 1)
    if (ch > max || ch < min) {
      this.cursor--
      return true
    }
    ch -= min
    if ((s[ch >>> 3] & (1 << (ch & 7))) == 0) {
      this.cursor--
      return true
    }
    return false
  }
  this.eq_s = function (s) {
    if (this.limit - this.cursor < s.length) return false
    if (this.current.slice(this.cursor, this.cursor + s.length) != s) {
      return false
    }
    this.cursor += s.length
    return true
  }
  this.eq_s_b = function (s) {
    if (this.cursor - this.limit_backward < s.length) return false
    if (this.current.slice(this.cursor - s.length, this.cursor) != s) {
      return false
    }
    this.cursor -= s.length
    return true
  }
  this.find_among = function (v) {
    var i = 0
    var j = v.length
    var c = this.cursor
    var l = this.limit
    var common_i = 0
    var common_j = 0
    var first_key_inspected = false
    while (true) {
      var k = i + ((j - i) >>> 1)
      var diff = 0
      var common = common_i < common_j ? common_i : common_j
      var w = v[k]
      var i2
      for (i2 = common; i2 < w[0].length; i2++) {
        if (c + common == l) {
          diff = -1
          break
        }
        diff = this.current.charCodeAt(c + common) - w[0].charCodeAt(i2)
        if (diff != 0) break
        common++
      }
      if (diff < 0) {
        j = k
        common_j = common
      } else {
        i = k
        common_i = common
      }
      if (j - i <= 1) {
        if (i > 0) break
        if (j == i) break
        if (first_key_inspected) break
        first_key_inspected = true
      }
    }
    do {
      var w = v[i]
      if (common_i >= w[0].length) {
        this.cursor = c + w[0].length
        if (w.length < 4) return w[2]
        var res = w[3](this)
        this.cursor = c + w[0].length
        if (res) return w[2]
      }
      i = w[1]
    } while (i >= 0)
    return 0
  }
  this.find_among_b = function (v) {
    var i = 0
    var j = v.length
    var c = this.cursor
    var lb = this.limit_backward
    var common_i = 0
    var common_j = 0
    var first_key_inspected = false
    while (true) {
      var k = i + ((j - i) >> 1)
      var diff = 0
      var common = common_i < common_j ? common_i : common_j
      var w = v[k]
      var i2
      for (i2 = w[0].length - 1 - common; i2 >= 0; i2--) {
        if (c - common == lb) {
          diff = -1
          break
        }
        diff = this.current.charCodeAt(c - 1 - common) - w[0].charCodeAt(i2)
        if (diff != 0) break
        common++
      }
      if (diff < 0) {
        j = k
        common_j = common
      } else {
        i = k
        common_i = common
      }
      if (j - i <= 1) {
        if (i > 0) break
        if (j == i) break
        if (first_key_inspected) break
        first_key_inspected = true
      }
    }
    do {
      var w = v[i]
      if (common_i >= w[0].length) {
        this.cursor = c - w[0].length
        if (w.length < 4) return w[2]
        var res = w[3](this)
        this.cursor = c - w[0].length
        if (res) return w[2]
      }
      i = w[1]
    } while (i >= 0)
    return 0
  }
  this.replace_s = function (c_bra, c_ket, s) {
    var adjustment = s.length - (c_ket - c_bra)
    this.current = this.current.slice(0, c_bra) + s + this.current.slice(c_ket)
    this.limit += adjustment
    if (this.cursor >= c_ket) this.cursor += adjustment
    else if (this.cursor > c_bra) this.cursor = c_bra
    return adjustment
  }
  this.slice_check = function () {
    if (
      this.bra < 0 ||
      this.bra > this.ket ||
      this.ket > this.limit ||
      this.limit > this.current.length
    ) {
      return false
    }
    return true
  }
  this.slice_from = function (s) {
    var result = false
    if (this.slice_check()) {
      this.replace_s(this.bra, this.ket, s)
      result = true
    }
    return result
  }
  this.slice_del = function () {
    return this.slice_from('')
  }
  this.insert = function (c_bra, c_ket, s) {
    var adjustment = this.replace_s(c_bra, c_ket, s)
    if (c_bra <= this.bra) this.bra += adjustment
    if (c_bra <= this.ket) this.ket += adjustment
  }
  this.slice_to = function () {
    var result = ''
    if (this.slice_check()) {
      result = this.current.slice(this.bra, this.ket)
    }
    return result
  }
  this.assign_to = function () {
    return this.current.slice(0, this.limit)
  }
}
const DanishStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['hed', -1, 1],
    ['ethed', 0, 1],
    ['ered', -1, 1],
    ['e', -1, 1],
    ['erede', 3, 1],
    ['ende', 3, 1],
    ['erende', 5, 1],
    ['ene', 3, 1],
    ['erne', 3, 1],
    ['ere', 3, 1],
    ['en', -1, 1],
    ['heden', 10, 1],
    ['eren', 10, 1],
    ['er', -1, 1],
    ['heder', 13, 1],
    ['erer', 13, 1],
    ['s', -1, 2],
    ['heds', 16, 1],
    ['es', 16, 1],
    ['endes', 18, 1],
    ['erendes', 19, 1],
    ['enes', 18, 1],
    ['ernes', 18, 1],
    ['eres', 18, 1],
    ['ens', 16, 1],
    ['hedens', 24, 1],
    ['erens', 24, 1],
    ['ers', 16, 1],
    ['ets', 16, 1],
    ['erets', 28, 1],
    ['et', -1, 1],
    ['eret', 30, 1],
  ]
  var a_1 = [
    ['gd', -1, -1],
    ['dt', -1, -1],
    ['gt', -1, -1],
    ['kt', -1, -1],
  ]
  var a_2 = [
    ['ig', -1, 1],
    ['lig', 0, 1],
    ['elig', 1, 1],
    ['els', -1, 1],
    ['løst', -1, 2],
  ]
  var g_c = [119, 223, 119, 1]
  var g_v = [17, 65, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 48, 0, 128]
  var g_s_ending = [239, 254, 42, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 16]
  var I_x = 0
  var I_p1 = 0
  var S_ch = ''
  function r_mark_regions() {
    I_p1 = base.limit
    var v_1 = base.cursor
    {
      var c1 = base.cursor + 3
      if (c1 > base.limit) {
        return false
      }
      base.cursor = c1
    }
    I_x = base.cursor
    base.cursor = v_1
    golab0: while (true) {
      var v_2 = base.cursor
      lab1: {
        if (!base.in_grouping(g_v, 97, 248)) {
          break lab1
        }
        base.cursor = v_2
        break golab0
      }
      base.cursor = v_2
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab2: while (true) {
      lab3: {
        if (!base.out_grouping(g_v, 97, 248)) {
          break lab3
        }
        break golab2
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p1 = base.cursor
    lab4: {
      if (!(I_p1 < I_x)) {
        break lab4
      }
      I_p1 = I_x
    }
    return true
  }
  function r_main_suffix() {
    var among_var
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    among_var = base.find_among_b(a_0)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.in_grouping_b(g_s_ending, 97, 229)) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_consonant_pair() {
    var v_1 = base.limit - base.cursor
    if (base.cursor < I_p1) {
      return false
    }
    var v_3 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    if (base.find_among_b(a_1) == 0) {
      base.limit_backward = v_3
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_3
    base.cursor = base.limit - v_1
    if (base.cursor <= base.limit_backward) {
      return false
    }
    base.cursor--
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_other_suffix() {
    var among_var
    var v_1 = base.limit - base.cursor
    lab0: {
      base.ket = base.cursor
      if (!base.eq_s_b('st')) {
        break lab0
      }
      base.bra = base.cursor
      if (!base.eq_s_b('ig')) {
        break lab0
      }
      if (!base.slice_del()) {
        return false
      }
    }
    base.cursor = base.limit - v_1
    if (base.cursor < I_p1) {
      return false
    }
    var v_3 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    among_var = base.find_among_b(a_2)
    if (among_var == 0) {
      base.limit_backward = v_3
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_3
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        var v_4 = base.limit - base.cursor
        r_consonant_pair()
        base.cursor = base.limit - v_4
        break
      case 2:
        if (!base.slice_from('løs')) {
          return false
        }
        break
    }
    return true
  }
  function r_undouble() {
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    if (!base.in_grouping_b(g_c, 98, 122)) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    S_ch = base.slice_to()
    if (S_ch == '') {
      return false
    }
    base.limit_backward = v_2
    if (!base.eq_s_b(S_ch)) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_mark_regions()
      base.cursor = v_1
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_2 = base.limit - base.cursor
      r_main_suffix()
      base.cursor = base.limit - v_2
      var v_3 = base.limit - base.cursor
      r_consonant_pair()
      base.cursor = base.limit - v_3
      var v_4 = base.limit - base.cursor
      r_other_suffix()
      base.cursor = base.limit - v_4
      var v_5 = base.limit - base.cursor
      r_undouble()
      base.cursor = base.limit - v_5
      base.cursor = base.limit_backward
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const DutchStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['', -1, 6],
    ['á', 0, 1],
    ['ä', 0, 1],
    ['é', 0, 2],
    ['ë', 0, 2],
    ['í', 0, 3],
    ['ï', 0, 3],
    ['ó', 0, 4],
    ['ö', 0, 4],
    ['ú', 0, 5],
    ['ü', 0, 5],
  ]
  var a_1 = [
    ['', -1, 3],
    ['I', 0, 2],
    ['Y', 0, 1],
  ]
  var a_2 = [
    ['dd', -1, -1],
    ['kk', -1, -1],
    ['tt', -1, -1],
  ]
  var a_3 = [
    ['ene', -1, 2],
    ['se', -1, 3],
    ['en', -1, 2],
    ['heden', 2, 1],
    ['s', -1, 3],
  ]
  var a_4 = [
    ['end', -1, 1],
    ['ig', -1, 2],
    ['ing', -1, 1],
    ['lijk', -1, 3],
    ['baar', -1, 4],
    ['bar', -1, 5],
  ]
  var a_5 = [
    ['aa', -1, -1],
    ['ee', -1, -1],
    ['oo', -1, -1],
    ['uu', -1, -1],
  ]
  var g_v = [17, 65, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128]
  var g_v_I = [1, 0, 0, 17, 65, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128]
  var g_v_j = [17, 67, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128]
  var I_p2 = 0
  var I_p1 = 0
  var B_e_found = false
  function r_prelude() {
    var among_var
    var v_1 = base.cursor
    while (true) {
      var v_2 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_0)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('a')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('e')) {
              return false
            }
            break
          case 3:
            if (!base.slice_from('i')) {
              return false
            }
            break
          case 4:
            if (!base.slice_from('o')) {
              return false
            }
            break
          case 5:
            if (!base.slice_from('u')) {
              return false
            }
            break
          case 6:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_2
      break
    }
    base.cursor = v_1
    var v_3 = base.cursor
    lab1: {
      base.bra = base.cursor
      if (!base.eq_s('y')) {
        base.cursor = v_3
        break lab1
      }
      base.ket = base.cursor
      if (!base.slice_from('Y')) {
        return false
      }
    }
    while (true) {
      var v_4 = base.cursor
      lab2: {
        golab3: while (true) {
          var v_5 = base.cursor
          lab4: {
            if (!base.in_grouping(g_v, 97, 232)) {
              break lab4
            }
            base.bra = base.cursor
            lab5: {
              var v_6 = base.cursor
              lab6: {
                if (!base.eq_s('i')) {
                  break lab6
                }
                base.ket = base.cursor
                if (!base.in_grouping(g_v, 97, 232)) {
                  break lab6
                }
                if (!base.slice_from('I')) {
                  return false
                }
                break lab5
              }
              base.cursor = v_6
              if (!base.eq_s('y')) {
                break lab4
              }
              base.ket = base.cursor
              if (!base.slice_from('Y')) {
                return false
              }
            }
            base.cursor = v_5
            break golab3
          }
          base.cursor = v_5
          if (base.cursor >= base.limit) {
            break lab2
          }
          base.cursor++
        }
        continue
      }
      base.cursor = v_4
      break
    }
    return true
  }
  function r_mark_regions() {
    I_p1 = base.limit
    I_p2 = base.limit
    golab0: while (true) {
      lab1: {
        if (!base.in_grouping(g_v, 97, 232)) {
          break lab1
        }
        break golab0
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab2: while (true) {
      lab3: {
        if (!base.out_grouping(g_v, 97, 232)) {
          break lab3
        }
        break golab2
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p1 = base.cursor
    lab4: {
      if (!(I_p1 < 3)) {
        break lab4
      }
      I_p1 = 3
    }
    golab5: while (true) {
      lab6: {
        if (!base.in_grouping(g_v, 97, 232)) {
          break lab6
        }
        break golab5
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab7: while (true) {
      lab8: {
        if (!base.out_grouping(g_v, 97, 232)) {
          break lab8
        }
        break golab7
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p2 = base.cursor
    return true
  }
  function r_postlude() {
    var among_var
    while (true) {
      var v_1 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_1)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('y')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('i')) {
              return false
            }
            break
          case 3:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_undouble() {
    var v_1 = base.limit - base.cursor
    if (base.find_among_b(a_2) == 0) {
      return false
    }
    base.cursor = base.limit - v_1
    base.ket = base.cursor
    if (base.cursor <= base.limit_backward) {
      return false
    }
    base.cursor--
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_e_ending() {
    B_e_found = false
    base.ket = base.cursor
    if (!base.eq_s_b('e')) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    var v_1 = base.limit - base.cursor
    if (!base.out_grouping_b(g_v, 97, 232)) {
      return false
    }
    base.cursor = base.limit - v_1
    if (!base.slice_del()) {
      return false
    }
    B_e_found = true
    if (!r_undouble()) {
      return false
    }
    return true
  }
  function r_en_ending() {
    if (!r_R1()) {
      return false
    }
    var v_1 = base.limit - base.cursor
    if (!base.out_grouping_b(g_v, 97, 232)) {
      return false
    }
    base.cursor = base.limit - v_1
    {
      var v_2 = base.limit - base.cursor
      lab0: {
        if (!base.eq_s_b('gem')) {
          break lab0
        }
        return false
      }
      base.cursor = base.limit - v_2
    }
    if (!base.slice_del()) {
      return false
    }
    if (!r_undouble()) {
      return false
    }
    return true
  }
  function r_standard_suffix() {
    var among_var
    var v_1 = base.limit - base.cursor
    lab0: {
      base.ket = base.cursor
      among_var = base.find_among_b(a_3)
      if (among_var == 0) {
        break lab0
      }
      base.bra = base.cursor
      switch (among_var) {
        case 1:
          if (!r_R1()) {
            break lab0
          }
          if (!base.slice_from('heid')) {
            return false
          }
          break
        case 2:
          if (!r_en_ending()) {
            break lab0
          }
          break
        case 3:
          if (!r_R1()) {
            break lab0
          }
          if (!base.out_grouping_b(g_v_j, 97, 232)) {
            break lab0
          }
          if (!base.slice_del()) {
            return false
          }
          break
      }
    }
    base.cursor = base.limit - v_1
    var v_2 = base.limit - base.cursor
    r_e_ending()
    base.cursor = base.limit - v_2
    var v_3 = base.limit - base.cursor
    lab1: {
      base.ket = base.cursor
      if (!base.eq_s_b('heid')) {
        break lab1
      }
      base.bra = base.cursor
      if (!r_R2()) {
        break lab1
      }
      {
        var v_4 = base.limit - base.cursor
        lab2: {
          if (!base.eq_s_b('c')) {
            break lab2
          }
          break lab1
        }
        base.cursor = base.limit - v_4
      }
      if (!base.slice_del()) {
        return false
      }
      base.ket = base.cursor
      if (!base.eq_s_b('en')) {
        break lab1
      }
      base.bra = base.cursor
      if (!r_en_ending()) {
        break lab1
      }
    }
    base.cursor = base.limit - v_3
    var v_5 = base.limit - base.cursor
    lab3: {
      base.ket = base.cursor
      among_var = base.find_among_b(a_4)
      if (among_var == 0) {
        break lab3
      }
      base.bra = base.cursor
      switch (among_var) {
        case 1:
          if (!r_R2()) {
            break lab3
          }
          if (!base.slice_del()) {
            return false
          }
          lab4: {
            var v_6 = base.limit - base.cursor
            lab5: {
              base.ket = base.cursor
              if (!base.eq_s_b('ig')) {
                break lab5
              }
              base.bra = base.cursor
              if (!r_R2()) {
                break lab5
              }
              {
                var v_7 = base.limit - base.cursor
                lab6: {
                  if (!base.eq_s_b('e')) {
                    break lab6
                  }
                  break lab5
                }
                base.cursor = base.limit - v_7
              }
              if (!base.slice_del()) {
                return false
              }
              break lab4
            }
            base.cursor = base.limit - v_6
            if (!r_undouble()) {
              break lab3
            }
          }
          break
        case 2:
          if (!r_R2()) {
            break lab3
          }
          {
            var v_8 = base.limit - base.cursor
            lab7: {
              if (!base.eq_s_b('e')) {
                break lab7
              }
              break lab3
            }
            base.cursor = base.limit - v_8
          }
          if (!base.slice_del()) {
            return false
          }
          break
        case 3:
          if (!r_R2()) {
            break lab3
          }
          if (!base.slice_del()) {
            return false
          }
          if (!r_e_ending()) {
            break lab3
          }
          break
        case 4:
          if (!r_R2()) {
            break lab3
          }
          if (!base.slice_del()) {
            return false
          }
          break
        case 5:
          if (!r_R2()) {
            break lab3
          }
          if (!B_e_found) {
            break lab3
          }
          if (!base.slice_del()) {
            return false
          }
          break
      }
    }
    base.cursor = base.limit - v_5
    var v_9 = base.limit - base.cursor
    lab8: {
      if (!base.out_grouping_b(g_v_I, 73, 232)) {
        break lab8
      }
      var v_10 = base.limit - base.cursor
      if (base.find_among_b(a_5) == 0) {
        break lab8
      }
      if (!base.out_grouping_b(g_v, 97, 232)) {
        break lab8
      }
      base.cursor = base.limit - v_10
      base.ket = base.cursor
      if (base.cursor <= base.limit_backward) {
        break lab8
      }
      base.cursor--
      base.bra = base.cursor
      if (!base.slice_del()) {
        return false
      }
    }
    base.cursor = base.limit - v_9
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_prelude()
      base.cursor = v_1
      var v_2 = base.cursor
      r_mark_regions()
      base.cursor = v_2
      base.limit_backward = base.cursor
      base.cursor = base.limit
      r_standard_suffix()
      base.cursor = base.limit_backward
      var v_4 = base.cursor
      r_postlude()
      base.cursor = v_4
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const EnglishStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['arsen', -1, -1],
    ['commun', -1, -1],
    ['gener', -1, -1],
  ]
  var a_1 = [
    ["'", -1, 1],
    ["'s'", 0, 1],
    ["'s", -1, 1],
  ]
  var a_2 = [
    ['ied', -1, 2],
    ['s', -1, 3],
    ['ies', 1, 2],
    ['sses', 1, 1],
    ['ss', 1, -1],
    ['us', 1, -1],
  ]
  var a_3 = [
    ['', -1, 3],
    ['bb', 0, 2],
    ['dd', 0, 2],
    ['ff', 0, 2],
    ['gg', 0, 2],
    ['bl', 0, 1],
    ['mm', 0, 2],
    ['nn', 0, 2],
    ['pp', 0, 2],
    ['rr', 0, 2],
    ['at', 0, 1],
    ['tt', 0, 2],
    ['iz', 0, 1],
  ]
  var a_4 = [
    ['ed', -1, 2],
    ['eed', 0, 1],
    ['ing', -1, 2],
    ['edly', -1, 2],
    ['eedly', 3, 1],
    ['ingly', -1, 2],
  ]
  var a_5 = [
    ['anci', -1, 3],
    ['enci', -1, 2],
    ['ogi', -1, 13],
    ['li', -1, 15],
    ['bli', 3, 12],
    ['abli', 4, 4],
    ['alli', 3, 8],
    ['fulli', 3, 9],
    ['lessli', 3, 14],
    ['ousli', 3, 10],
    ['entli', 3, 5],
    ['aliti', -1, 8],
    ['biliti', -1, 12],
    ['iviti', -1, 11],
    ['tional', -1, 1],
    ['ational', 14, 7],
    ['alism', -1, 8],
    ['ation', -1, 7],
    ['ization', 17, 6],
    ['izer', -1, 6],
    ['ator', -1, 7],
    ['iveness', -1, 11],
    ['fulness', -1, 9],
    ['ousness', -1, 10],
  ]
  var a_6 = [
    ['icate', -1, 4],
    ['ative', -1, 6],
    ['alize', -1, 3],
    ['iciti', -1, 4],
    ['ical', -1, 4],
    ['tional', -1, 1],
    ['ational', 5, 2],
    ['ful', -1, 5],
    ['ness', -1, 5],
  ]
  var a_7 = [
    ['ic', -1, 1],
    ['ance', -1, 1],
    ['ence', -1, 1],
    ['able', -1, 1],
    ['ible', -1, 1],
    ['ate', -1, 1],
    ['ive', -1, 1],
    ['ize', -1, 1],
    ['iti', -1, 1],
    ['al', -1, 1],
    ['ism', -1, 1],
    ['ion', -1, 2],
    ['er', -1, 1],
    ['ous', -1, 1],
    ['ant', -1, 1],
    ['ent', -1, 1],
    ['ment', 15, 1],
    ['ement', 16, 1],
  ]
  var a_8 = [
    ['e', -1, 1],
    ['l', -1, 2],
  ]
  var a_9 = [
    ['succeed', -1, -1],
    ['proceed', -1, -1],
    ['exceed', -1, -1],
    ['canning', -1, -1],
    ['inning', -1, -1],
    ['earring', -1, -1],
    ['herring', -1, -1],
    ['outing', -1, -1],
  ]
  var a_10 = [
    ['andes', -1, -1],
    ['atlas', -1, -1],
    ['bias', -1, -1],
    ['cosmos', -1, -1],
    ['dying', -1, 3],
    ['early', -1, 9],
    ['gently', -1, 7],
    ['howe', -1, -1],
    ['idly', -1, 6],
    ['lying', -1, 4],
    ['news', -1, -1],
    ['only', -1, 10],
    ['singly', -1, 11],
    ['skies', -1, 2],
    ['skis', -1, 1],
    ['sky', -1, -1],
    ['tying', -1, 5],
    ['ugly', -1, 8],
  ]
  var g_v = [17, 65, 16, 1]
  var g_v_WXY = [1, 17, 65, 208, 1]
  var g_valid_LI = [55, 141, 2]
  var B_Y_found = false
  var I_p2 = 0
  var I_p1 = 0
  function r_prelude() {
    B_Y_found = false
    var v_1 = base.cursor
    lab0: {
      base.bra = base.cursor
      if (!base.eq_s("'")) {
        break lab0
      }
      base.ket = base.cursor
      if (!base.slice_del()) {
        return false
      }
    }
    base.cursor = v_1
    var v_2 = base.cursor
    lab1: {
      base.bra = base.cursor
      if (!base.eq_s('y')) {
        break lab1
      }
      base.ket = base.cursor
      if (!base.slice_from('Y')) {
        return false
      }
      B_Y_found = true
    }
    base.cursor = v_2
    var v_3 = base.cursor
    lab2: {
      while (true) {
        var v_4 = base.cursor
        lab3: {
          golab4: while (true) {
            var v_5 = base.cursor
            lab5: {
              if (!base.in_grouping(g_v, 97, 121)) {
                break lab5
              }
              base.bra = base.cursor
              if (!base.eq_s('y')) {
                break lab5
              }
              base.ket = base.cursor
              base.cursor = v_5
              break golab4
            }
            base.cursor = v_5
            if (base.cursor >= base.limit) {
              break lab3
            }
            base.cursor++
          }
          if (!base.slice_from('Y')) {
            return false
          }
          B_Y_found = true
          continue
        }
        base.cursor = v_4
        break
      }
    }
    base.cursor = v_3
    return true
  }
  function r_mark_regions() {
    I_p1 = base.limit
    I_p2 = base.limit
    var v_1 = base.cursor
    lab0: {
      lab1: {
        var v_2 = base.cursor
        lab2: {
          if (base.find_among(a_0) == 0) {
            break lab2
          }
          break lab1
        }
        base.cursor = v_2
        golab3: while (true) {
          lab4: {
            if (!base.in_grouping(g_v, 97, 121)) {
              break lab4
            }
            break golab3
          }
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
        golab5: while (true) {
          lab6: {
            if (!base.out_grouping(g_v, 97, 121)) {
              break lab6
            }
            break golab5
          }
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
      }
      I_p1 = base.cursor
      golab7: while (true) {
        lab8: {
          if (!base.in_grouping(g_v, 97, 121)) {
            break lab8
          }
          break golab7
        }
        if (base.cursor >= base.limit) {
          break lab0
        }
        base.cursor++
      }
      golab9: while (true) {
        lab10: {
          if (!base.out_grouping(g_v, 97, 121)) {
            break lab10
          }
          break golab9
        }
        if (base.cursor >= base.limit) {
          break lab0
        }
        base.cursor++
      }
      I_p2 = base.cursor
    }
    base.cursor = v_1
    return true
  }
  function r_shortv() {
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        if (!base.out_grouping_b(g_v_WXY, 89, 121)) {
          break lab1
        }
        if (!base.in_grouping_b(g_v, 97, 121)) {
          break lab1
        }
        if (!base.out_grouping_b(g_v, 97, 121)) {
          break lab1
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      if (!base.out_grouping_b(g_v, 97, 121)) {
        return false
      }
      if (!base.in_grouping_b(g_v, 97, 121)) {
        return false
      }
      if (base.cursor > base.limit_backward) {
        return false
      }
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_Step_1a() {
    var among_var
    var v_1 = base.limit - base.cursor
    lab0: {
      base.ket = base.cursor
      if (base.find_among_b(a_1) == 0) {
        base.cursor = base.limit - v_1
        break lab0
      }
      base.bra = base.cursor
      if (!base.slice_del()) {
        return false
      }
    }
    base.ket = base.cursor
    among_var = base.find_among_b(a_2)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!base.slice_from('ss')) {
          return false
        }
        break
      case 2:
        lab1: {
          var v_2 = base.limit - base.cursor
          lab2: {
            {
              var c1 = base.cursor - 2
              if (c1 < base.limit_backward) {
                break lab2
              }
              base.cursor = c1
            }
            if (!base.slice_from('i')) {
              return false
            }
            break lab1
          }
          base.cursor = base.limit - v_2
          if (!base.slice_from('ie')) {
            return false
          }
        }
        break
      case 3:
        if (base.cursor <= base.limit_backward) {
          return false
        }
        base.cursor--
        golab3: while (true) {
          lab4: {
            if (!base.in_grouping_b(g_v, 97, 121)) {
              break lab4
            }
            break golab3
          }
          if (base.cursor <= base.limit_backward) {
            return false
          }
          base.cursor--
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_Step_1b() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_4)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_R1()) {
          return false
        }
        if (!base.slice_from('ee')) {
          return false
        }
        break
      case 2:
        var v_1 = base.limit - base.cursor
        golab0: while (true) {
          lab1: {
            if (!base.in_grouping_b(g_v, 97, 121)) {
              break lab1
            }
            break golab0
          }
          if (base.cursor <= base.limit_backward) {
            return false
          }
          base.cursor--
        }
        base.cursor = base.limit - v_1
        if (!base.slice_del()) {
          return false
        }
        var v_3 = base.limit - base.cursor
        among_var = base.find_among_b(a_3)
        if (among_var == 0) {
          return false
        }
        base.cursor = base.limit - v_3
        switch (among_var) {
          case 1:
            {
              var c1 = base.cursor
              base.insert(base.cursor, base.cursor, 'e')
              base.cursor = c1
            }
            break
          case 2:
            base.ket = base.cursor
            if (base.cursor <= base.limit_backward) {
              return false
            }
            base.cursor--
            base.bra = base.cursor
            if (!base.slice_del()) {
              return false
            }
            break
          case 3:
            if (base.cursor != I_p1) {
              return false
            }
            var v_4 = base.limit - base.cursor
            if (!r_shortv()) {
              return false
            }
            base.cursor = base.limit - v_4
            {
              var c2 = base.cursor
              base.insert(base.cursor, base.cursor, 'e')
              base.cursor = c2
            }
            break
        }
        break
    }
    return true
  }
  function r_Step_1c() {
    base.ket = base.cursor
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        if (!base.eq_s_b('y')) {
          break lab1
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      if (!base.eq_s_b('Y')) {
        return false
      }
    }
    base.bra = base.cursor
    if (!base.out_grouping_b(g_v, 97, 121)) {
      return false
    }
    lab2: {
      if (base.cursor > base.limit_backward) {
        break lab2
      }
      return false
    }
    if (!base.slice_from('i')) {
      return false
    }
    return true
  }
  function r_Step_2() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_5)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_from('tion')) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('ence')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('ance')) {
          return false
        }
        break
      case 4:
        if (!base.slice_from('able')) {
          return false
        }
        break
      case 5:
        if (!base.slice_from('ent')) {
          return false
        }
        break
      case 6:
        if (!base.slice_from('ize')) {
          return false
        }
        break
      case 7:
        if (!base.slice_from('ate')) {
          return false
        }
        break
      case 8:
        if (!base.slice_from('al')) {
          return false
        }
        break
      case 9:
        if (!base.slice_from('ful')) {
          return false
        }
        break
      case 10:
        if (!base.slice_from('ous')) {
          return false
        }
        break
      case 11:
        if (!base.slice_from('ive')) {
          return false
        }
        break
      case 12:
        if (!base.slice_from('ble')) {
          return false
        }
        break
      case 13:
        if (!base.eq_s_b('l')) {
          return false
        }
        if (!base.slice_from('og')) {
          return false
        }
        break
      case 14:
        if (!base.slice_from('less')) {
          return false
        }
        break
      case 15:
        if (!base.in_grouping_b(g_valid_LI, 99, 116)) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_Step_3() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_6)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_from('tion')) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('ate')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('al')) {
          return false
        }
        break
      case 4:
        if (!base.slice_from('ic')) {
          return false
        }
        break
      case 5:
        if (!base.slice_del()) {
          return false
        }
        break
      case 6:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_Step_4() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_7)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R2()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        lab0: {
          var v_1 = base.limit - base.cursor
          lab1: {
            if (!base.eq_s_b('s')) {
              break lab1
            }
            break lab0
          }
          base.cursor = base.limit - v_1
          if (!base.eq_s_b('t')) {
            return false
          }
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_Step_5() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_8)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        lab0: {
          var v_1 = base.limit - base.cursor
          lab1: {
            if (!r_R2()) {
              break lab1
            }
            break lab0
          }
          base.cursor = base.limit - v_1
          if (!r_R1()) {
            return false
          }
          {
            var v_2 = base.limit - base.cursor
            lab2: {
              if (!r_shortv()) {
                break lab2
              }
              return false
            }
            base.cursor = base.limit - v_2
          }
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!r_R2()) {
          return false
        }
        if (!base.eq_s_b('l')) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_exception2() {
    base.ket = base.cursor
    if (base.find_among_b(a_9) == 0) {
      return false
    }
    base.bra = base.cursor
    if (base.cursor > base.limit_backward) {
      return false
    }
    return true
  }
  function r_exception1() {
    var among_var
    base.bra = base.cursor
    among_var = base.find_among(a_10)
    if (among_var == 0) {
      return false
    }
    base.ket = base.cursor
    if (base.cursor < base.limit) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_from('ski')) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('sky')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('die')) {
          return false
        }
        break
      case 4:
        if (!base.slice_from('lie')) {
          return false
        }
        break
      case 5:
        if (!base.slice_from('tie')) {
          return false
        }
        break
      case 6:
        if (!base.slice_from('idl')) {
          return false
        }
        break
      case 7:
        if (!base.slice_from('gentl')) {
          return false
        }
        break
      case 8:
        if (!base.slice_from('ugli')) {
          return false
        }
        break
      case 9:
        if (!base.slice_from('earli')) {
          return false
        }
        break
      case 10:
        if (!base.slice_from('onli')) {
          return false
        }
        break
      case 11:
        if (!base.slice_from('singl')) {
          return false
        }
        break
    }
    return true
  }
  function r_postlude() {
    if (!B_Y_found) {
      return false
    }
    while (true) {
      var v_1 = base.cursor
      lab0: {
        golab1: while (true) {
          var v_2 = base.cursor
          lab2: {
            base.bra = base.cursor
            if (!base.eq_s('Y')) {
              break lab2
            }
            base.ket = base.cursor
            base.cursor = v_2
            break golab1
          }
          base.cursor = v_2
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
        if (!base.slice_from('y')) {
          return false
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      lab0: {
        var v_1 = base.cursor
        lab1: {
          if (!r_exception1()) {
            break lab1
          }
          break lab0
        }
        base.cursor = v_1
        lab2: {
          {
            var v_2 = base.cursor
            lab3: {
              {
                var c1 = base.cursor + 3
                if (c1 > base.limit) {
                  break lab3
                }
                base.cursor = c1
              }
              break lab2
            }
            base.cursor = v_2
          }
          break lab0
        }
        base.cursor = v_1
        r_prelude()
        r_mark_regions()
        base.limit_backward = base.cursor
        base.cursor = base.limit
        var v_5 = base.limit - base.cursor
        r_Step_1a()
        base.cursor = base.limit - v_5
        lab4: {
          var v_6 = base.limit - base.cursor
          lab5: {
            if (!r_exception2()) {
              break lab5
            }
            break lab4
          }
          base.cursor = base.limit - v_6
          var v_7 = base.limit - base.cursor
          r_Step_1b()
          base.cursor = base.limit - v_7
          var v_8 = base.limit - base.cursor
          r_Step_1c()
          base.cursor = base.limit - v_8
          var v_9 = base.limit - base.cursor
          r_Step_2()
          base.cursor = base.limit - v_9
          var v_10 = base.limit - base.cursor
          r_Step_3()
          base.cursor = base.limit - v_10
          var v_11 = base.limit - base.cursor
          r_Step_4()
          base.cursor = base.limit - v_11
          var v_12 = base.limit - base.cursor
          r_Step_5()
          base.cursor = base.limit - v_12
        }
        base.cursor = base.limit_backward
        var v_13 = base.cursor
        r_postlude()
        base.cursor = v_13
      }
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const FinnishStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['pa', -1, 1],
    ['sti', -1, 2],
    ['kaan', -1, 1],
    ['han', -1, 1],
    ['kin', -1, 1],
    ['hän', -1, 1],
    ['kään', -1, 1],
    ['ko', -1, 1],
    ['pä', -1, 1],
    ['kö', -1, 1],
  ]
  var a_1 = [
    ['lla', -1, -1],
    ['na', -1, -1],
    ['ssa', -1, -1],
    ['ta', -1, -1],
    ['lta', 3, -1],
    ['sta', 3, -1],
  ]
  var a_2 = [
    ['llä', -1, -1],
    ['nä', -1, -1],
    ['ssä', -1, -1],
    ['tä', -1, -1],
    ['ltä', 3, -1],
    ['stä', 3, -1],
  ]
  var a_3 = [
    ['lle', -1, -1],
    ['ine', -1, -1],
  ]
  var a_4 = [
    ['nsa', -1, 3],
    ['mme', -1, 3],
    ['nne', -1, 3],
    ['ni', -1, 2],
    ['si', -1, 1],
    ['an', -1, 4],
    ['en', -1, 6],
    ['än', -1, 5],
    ['nsä', -1, 3],
  ]
  var a_5 = [
    ['aa', -1, -1],
    ['ee', -1, -1],
    ['ii', -1, -1],
    ['oo', -1, -1],
    ['uu', -1, -1],
    ['ää', -1, -1],
    ['öö', -1, -1],
  ]
  var a_6 = [
    ['a', -1, 8],
    ['lla', 0, -1],
    ['na', 0, -1],
    ['ssa', 0, -1],
    ['ta', 0, -1],
    ['lta', 4, -1],
    ['sta', 4, -1],
    ['tta', 4, 2],
    ['lle', -1, -1],
    ['ine', -1, -1],
    ['ksi', -1, -1],
    ['n', -1, 7],
    ['han', 11, 1],
    ['den', 11, -1, r_VI],
    ['seen', 11, -1, r_LONG],
    ['hen', 11, 2],
    ['tten', 11, -1, r_VI],
    ['hin', 11, 3],
    ['siin', 11, -1, r_VI],
    ['hon', 11, 4],
    ['hän', 11, 5],
    ['hön', 11, 6],
    ['ä', -1, 8],
    ['llä', 22, -1],
    ['nä', 22, -1],
    ['ssä', 22, -1],
    ['tä', 22, -1],
    ['ltä', 26, -1],
    ['stä', 26, -1],
    ['ttä', 26, 2],
  ]
  var a_7 = [
    ['eja', -1, -1],
    ['mma', -1, 1],
    ['imma', 1, -1],
    ['mpa', -1, 1],
    ['impa', 3, -1],
    ['mmi', -1, 1],
    ['immi', 5, -1],
    ['mpi', -1, 1],
    ['impi', 7, -1],
    ['ejä', -1, -1],
    ['mmä', -1, 1],
    ['immä', 10, -1],
    ['mpä', -1, 1],
    ['impä', 12, -1],
  ]
  var a_8 = [
    ['i', -1, -1],
    ['j', -1, -1],
  ]
  var a_9 = [
    ['mma', -1, 1],
    ['imma', 0, -1],
  ]
  var g_AEI = [17, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8]
  var g_C = [119, 223, 119, 1]
  var g_V1 = [17, 65, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 32]
  var g_V2 = [17, 65, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 32]
  var g_particle_end = [17, 97, 24, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 32]
  var B_ending_removed = false
  var S_x = ''
  var I_p2 = 0
  var I_p1 = 0
  function r_mark_regions() {
    I_p1 = base.limit
    I_p2 = base.limit
    golab0: while (true) {
      var v_1 = base.cursor
      lab1: {
        if (!base.in_grouping(g_V1, 97, 246)) {
          break lab1
        }
        base.cursor = v_1
        break golab0
      }
      base.cursor = v_1
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab2: while (true) {
      lab3: {
        if (!base.out_grouping(g_V1, 97, 246)) {
          break lab3
        }
        break golab2
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p1 = base.cursor
    golab4: while (true) {
      var v_3 = base.cursor
      lab5: {
        if (!base.in_grouping(g_V1, 97, 246)) {
          break lab5
        }
        base.cursor = v_3
        break golab4
      }
      base.cursor = v_3
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab6: while (true) {
      lab7: {
        if (!base.out_grouping(g_V1, 97, 246)) {
          break lab7
        }
        break golab6
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p2 = base.cursor
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_particle_etc() {
    var among_var
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    among_var = base.find_among_b(a_0)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    switch (among_var) {
      case 1:
        if (!base.in_grouping_b(g_particle_end, 97, 246)) {
          return false
        }
        break
      case 2:
        if (!r_R2()) {
          return false
        }
        break
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_possessive() {
    var among_var
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    among_var = base.find_among_b(a_4)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    switch (among_var) {
      case 1:
        {
          var v_3 = base.limit - base.cursor
          lab0: {
            if (!base.eq_s_b('k')) {
              break lab0
            }
            return false
          }
          base.cursor = base.limit - v_3
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_del()) {
          return false
        }
        base.ket = base.cursor
        if (!base.eq_s_b('kse')) {
          return false
        }
        base.bra = base.cursor
        if (!base.slice_from('ksi')) {
          return false
        }
        break
      case 3:
        if (!base.slice_del()) {
          return false
        }
        break
      case 4:
        if (base.find_among_b(a_1) == 0) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 5:
        if (base.find_among_b(a_2) == 0) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 6:
        if (base.find_among_b(a_3) == 0) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_LONG() {
    if (base.find_among_b(a_5) == 0) {
      return false
    }
    return true
  }
  function r_VI() {
    if (!base.eq_s_b('i')) {
      return false
    }
    if (!base.in_grouping_b(g_V2, 97, 246)) {
      return false
    }
    return true
  }
  function r_case_ending() {
    var among_var
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    among_var = base.find_among_b(a_6)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    switch (among_var) {
      case 1:
        if (!base.eq_s_b('a')) {
          return false
        }
        break
      case 2:
        if (!base.eq_s_b('e')) {
          return false
        }
        break
      case 3:
        if (!base.eq_s_b('i')) {
          return false
        }
        break
      case 4:
        if (!base.eq_s_b('o')) {
          return false
        }
        break
      case 5:
        if (!base.eq_s_b('ä')) {
          return false
        }
        break
      case 6:
        if (!base.eq_s_b('ö')) {
          return false
        }
        break
      case 7:
        var v_3 = base.limit - base.cursor
        lab0: {
          var v_4 = base.limit - base.cursor
          lab1: {
            var v_5 = base.limit - base.cursor
            lab2: {
              if (!r_LONG()) {
                break lab2
              }
              break lab1
            }
            base.cursor = base.limit - v_5
            if (!base.eq_s_b('ie')) {
              base.cursor = base.limit - v_3
              break lab0
            }
          }
          base.cursor = base.limit - v_4
          if (base.cursor <= base.limit_backward) {
            base.cursor = base.limit - v_3
            break lab0
          }
          base.cursor--
          base.bra = base.cursor
        }
        break
      case 8:
        if (!base.in_grouping_b(g_V1, 97, 246)) {
          return false
        }
        if (!base.in_grouping_b(g_C, 98, 122)) {
          return false
        }
        break
    }
    if (!base.slice_del()) {
      return false
    }
    B_ending_removed = true
    return true
  }
  function r_other_endings() {
    var among_var
    if (base.cursor < I_p2) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p2
    base.ket = base.cursor
    among_var = base.find_among_b(a_7)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    switch (among_var) {
      case 1:
        {
          var v_3 = base.limit - base.cursor
          lab0: {
            if (!base.eq_s_b('po')) {
              break lab0
            }
            return false
          }
          base.cursor = base.limit - v_3
        }
        break
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_i_plural() {
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    if (base.find_among_b(a_8) == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_t_plural() {
    var among_var
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    if (!base.eq_s_b('t')) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    var v_3 = base.limit - base.cursor
    if (!base.in_grouping_b(g_V1, 97, 246)) {
      base.limit_backward = v_2
      return false
    }
    base.cursor = base.limit - v_3
    if (!base.slice_del()) {
      return false
    }
    base.limit_backward = v_2
    if (base.cursor < I_p2) {
      return false
    }
    var v_5 = base.limit_backward
    base.limit_backward = I_p2
    base.ket = base.cursor
    among_var = base.find_among_b(a_9)
    if (among_var == 0) {
      base.limit_backward = v_5
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_5
    switch (among_var) {
      case 1:
        {
          var v_6 = base.limit - base.cursor
          lab0: {
            if (!base.eq_s_b('po')) {
              break lab0
            }
            return false
          }
          base.cursor = base.limit - v_6
        }
        break
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_tidy() {
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    var v_3 = base.limit - base.cursor
    lab0: {
      var v_4 = base.limit - base.cursor
      if (!r_LONG()) {
        break lab0
      }
      base.cursor = base.limit - v_4
      base.ket = base.cursor
      if (base.cursor <= base.limit_backward) {
        break lab0
      }
      base.cursor--
      base.bra = base.cursor
      if (!base.slice_del()) {
        return false
      }
    }
    base.cursor = base.limit - v_3
    var v_5 = base.limit - base.cursor
    lab1: {
      base.ket = base.cursor
      if (!base.in_grouping_b(g_AEI, 97, 228)) {
        break lab1
      }
      base.bra = base.cursor
      if (!base.in_grouping_b(g_C, 98, 122)) {
        break lab1
      }
      if (!base.slice_del()) {
        return false
      }
    }
    base.cursor = base.limit - v_5
    var v_6 = base.limit - base.cursor
    lab2: {
      base.ket = base.cursor
      if (!base.eq_s_b('j')) {
        break lab2
      }
      base.bra = base.cursor
      lab3: {
        var v_7 = base.limit - base.cursor
        lab4: {
          if (!base.eq_s_b('o')) {
            break lab4
          }
          break lab3
        }
        base.cursor = base.limit - v_7
        if (!base.eq_s_b('u')) {
          break lab2
        }
      }
      if (!base.slice_del()) {
        return false
      }
    }
    base.cursor = base.limit - v_6
    var v_8 = base.limit - base.cursor
    lab5: {
      base.ket = base.cursor
      if (!base.eq_s_b('o')) {
        break lab5
      }
      base.bra = base.cursor
      if (!base.eq_s_b('j')) {
        break lab5
      }
      if (!base.slice_del()) {
        return false
      }
    }
    base.cursor = base.limit - v_8
    base.limit_backward = v_2
    golab6: while (true) {
      var v_9 = base.limit - base.cursor
      lab7: {
        if (!base.out_grouping_b(g_V1, 97, 246)) {
          break lab7
        }
        base.cursor = base.limit - v_9
        break golab6
      }
      base.cursor = base.limit - v_9
      if (base.cursor <= base.limit_backward) {
        return false
      }
      base.cursor--
    }
    base.ket = base.cursor
    if (!base.in_grouping_b(g_C, 98, 122)) {
      return false
    }
    base.bra = base.cursor
    S_x = base.slice_to()
    if (S_x == '') {
      return false
    }
    if (!base.eq_s_b(S_x)) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_mark_regions()
      base.cursor = v_1
      B_ending_removed = false
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_2 = base.limit - base.cursor
      r_particle_etc()
      base.cursor = base.limit - v_2
      var v_3 = base.limit - base.cursor
      r_possessive()
      base.cursor = base.limit - v_3
      var v_4 = base.limit - base.cursor
      r_case_ending()
      base.cursor = base.limit - v_4
      var v_5 = base.limit - base.cursor
      r_other_endings()
      base.cursor = base.limit - v_5
      lab0: {
        lab1: {
          if (!B_ending_removed) {
            break lab1
          }
          var v_7 = base.limit - base.cursor
          r_i_plural()
          base.cursor = base.limit - v_7
          break lab0
        }
        var v_8 = base.limit - base.cursor
        r_t_plural()
        base.cursor = base.limit - v_8
      }
      var v_9 = base.limit - base.cursor
      r_tidy()
      base.cursor = base.limit - v_9
      base.cursor = base.limit_backward
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const FrenchStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['col', -1, -1],
    ['par', -1, -1],
    ['tap', -1, -1],
  ]
  var a_1 = [
    ['', -1, 7],
    ['H', 0, 6],
    ['He', 1, 4],
    ['Hi', 1, 5],
    ['I', 0, 1],
    ['U', 0, 2],
    ['Y', 0, 3],
  ]
  var a_2 = [
    ['iqU', -1, 3],
    ['abl', -1, 3],
    ['Ièr', -1, 4],
    ['ièr', -1, 4],
    ['eus', -1, 2],
    ['iv', -1, 1],
  ]
  var a_3 = [
    ['ic', -1, 2],
    ['abil', -1, 1],
    ['iv', -1, 3],
  ]
  var a_4 = [
    ['iqUe', -1, 1],
    ['atrice', -1, 2],
    ['ance', -1, 1],
    ['ence', -1, 5],
    ['logie', -1, 3],
    ['able', -1, 1],
    ['isme', -1, 1],
    ['euse', -1, 11],
    ['iste', -1, 1],
    ['ive', -1, 8],
    ['if', -1, 8],
    ['usion', -1, 4],
    ['ation', -1, 2],
    ['ution', -1, 4],
    ['ateur', -1, 2],
    ['iqUes', -1, 1],
    ['atrices', -1, 2],
    ['ances', -1, 1],
    ['ences', -1, 5],
    ['logies', -1, 3],
    ['ables', -1, 1],
    ['ismes', -1, 1],
    ['euses', -1, 11],
    ['istes', -1, 1],
    ['ives', -1, 8],
    ['ifs', -1, 8],
    ['usions', -1, 4],
    ['ations', -1, 2],
    ['utions', -1, 4],
    ['ateurs', -1, 2],
    ['ments', -1, 15],
    ['ements', 30, 6],
    ['issements', 31, 12],
    ['ités', -1, 7],
    ['ment', -1, 15],
    ['ement', 34, 6],
    ['issement', 35, 12],
    ['amment', 34, 13],
    ['emment', 34, 14],
    ['aux', -1, 10],
    ['eaux', 39, 9],
    ['eux', -1, 1],
    ['ité', -1, 7],
  ]
  var a_5 = [
    ['ira', -1, 1],
    ['ie', -1, 1],
    ['isse', -1, 1],
    ['issante', -1, 1],
    ['i', -1, 1],
    ['irai', 4, 1],
    ['ir', -1, 1],
    ['iras', -1, 1],
    ['ies', -1, 1],
    ['îmes', -1, 1],
    ['isses', -1, 1],
    ['issantes', -1, 1],
    ['îtes', -1, 1],
    ['is', -1, 1],
    ['irais', 13, 1],
    ['issais', 13, 1],
    ['irions', -1, 1],
    ['issions', -1, 1],
    ['irons', -1, 1],
    ['issons', -1, 1],
    ['issants', -1, 1],
    ['it', -1, 1],
    ['irait', 21, 1],
    ['issait', 21, 1],
    ['issant', -1, 1],
    ['iraIent', -1, 1],
    ['issaIent', -1, 1],
    ['irent', -1, 1],
    ['issent', -1, 1],
    ['iront', -1, 1],
    ['ît', -1, 1],
    ['iriez', -1, 1],
    ['issiez', -1, 1],
    ['irez', -1, 1],
    ['issez', -1, 1],
  ]
  var a_6 = [
    ['a', -1, 3],
    ['era', 0, 2],
    ['asse', -1, 3],
    ['ante', -1, 3],
    ['ée', -1, 2],
    ['ai', -1, 3],
    ['erai', 5, 2],
    ['er', -1, 2],
    ['as', -1, 3],
    ['eras', 8, 2],
    ['âmes', -1, 3],
    ['asses', -1, 3],
    ['antes', -1, 3],
    ['âtes', -1, 3],
    ['ées', -1, 2],
    ['ais', -1, 3],
    ['erais', 15, 2],
    ['ions', -1, 1],
    ['erions', 17, 2],
    ['assions', 17, 3],
    ['erons', -1, 2],
    ['ants', -1, 3],
    ['és', -1, 2],
    ['ait', -1, 3],
    ['erait', 23, 2],
    ['ant', -1, 3],
    ['aIent', -1, 3],
    ['eraIent', 26, 2],
    ['èrent', -1, 2],
    ['assent', -1, 3],
    ['eront', -1, 2],
    ['ât', -1, 3],
    ['ez', -1, 2],
    ['iez', 32, 2],
    ['eriez', 33, 2],
    ['assiez', 33, 3],
    ['erez', 32, 2],
    ['é', -1, 2],
  ]
  var a_7 = [
    ['e', -1, 3],
    ['Ière', 0, 2],
    ['ière', 0, 2],
    ['ion', -1, 1],
    ['Ier', -1, 2],
    ['ier', -1, 2],
  ]
  var a_8 = [
    ['ell', -1, -1],
    ['eill', -1, -1],
    ['enn', -1, -1],
    ['onn', -1, -1],
    ['ett', -1, -1],
  ]
  var g_v = [17, 65, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 130, 103, 8, 5]
  var g_keep_with_s = [1, 65, 20, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128]
  var I_p2 = 0
  var I_p1 = 0
  var I_pV = 0
  function r_prelude() {
    while (true) {
      var v_1 = base.cursor
      lab0: {
        golab1: while (true) {
          var v_2 = base.cursor
          lab2: {
            lab3: {
              var v_3 = base.cursor
              lab4: {
                if (!base.in_grouping(g_v, 97, 251)) {
                  break lab4
                }
                base.bra = base.cursor
                lab5: {
                  var v_4 = base.cursor
                  lab6: {
                    if (!base.eq_s('u')) {
                      break lab6
                    }
                    base.ket = base.cursor
                    if (!base.in_grouping(g_v, 97, 251)) {
                      break lab6
                    }
                    if (!base.slice_from('U')) {
                      return false
                    }
                    break lab5
                  }
                  base.cursor = v_4
                  lab7: {
                    if (!base.eq_s('i')) {
                      break lab7
                    }
                    base.ket = base.cursor
                    if (!base.in_grouping(g_v, 97, 251)) {
                      break lab7
                    }
                    if (!base.slice_from('I')) {
                      return false
                    }
                    break lab5
                  }
                  base.cursor = v_4
                  if (!base.eq_s('y')) {
                    break lab4
                  }
                  base.ket = base.cursor
                  if (!base.slice_from('Y')) {
                    return false
                  }
                }
                break lab3
              }
              base.cursor = v_3
              lab8: {
                base.bra = base.cursor
                if (!base.eq_s('ë')) {
                  break lab8
                }
                base.ket = base.cursor
                if (!base.slice_from('He')) {
                  return false
                }
                break lab3
              }
              base.cursor = v_3
              lab9: {
                base.bra = base.cursor
                if (!base.eq_s('ï')) {
                  break lab9
                }
                base.ket = base.cursor
                if (!base.slice_from('Hi')) {
                  return false
                }
                break lab3
              }
              base.cursor = v_3
              lab10: {
                base.bra = base.cursor
                if (!base.eq_s('y')) {
                  break lab10
                }
                base.ket = base.cursor
                if (!base.in_grouping(g_v, 97, 251)) {
                  break lab10
                }
                if (!base.slice_from('Y')) {
                  return false
                }
                break lab3
              }
              base.cursor = v_3
              if (!base.eq_s('q')) {
                break lab2
              }
              base.bra = base.cursor
              if (!base.eq_s('u')) {
                break lab2
              }
              base.ket = base.cursor
              if (!base.slice_from('U')) {
                return false
              }
            }
            base.cursor = v_2
            break golab1
          }
          base.cursor = v_2
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_mark_regions() {
    I_pV = base.limit
    I_p1 = base.limit
    I_p2 = base.limit
    var v_1 = base.cursor
    lab0: {
      lab1: {
        var v_2 = base.cursor
        lab2: {
          if (!base.in_grouping(g_v, 97, 251)) {
            break lab2
          }
          if (!base.in_grouping(g_v, 97, 251)) {
            break lab2
          }
          if (base.cursor >= base.limit) {
            break lab2
          }
          base.cursor++
          break lab1
        }
        base.cursor = v_2
        lab3: {
          if (base.find_among(a_0) == 0) {
            break lab3
          }
          break lab1
        }
        base.cursor = v_2
        if (base.cursor >= base.limit) {
          break lab0
        }
        base.cursor++
        golab4: while (true) {
          lab5: {
            if (!base.in_grouping(g_v, 97, 251)) {
              break lab5
            }
            break golab4
          }
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
      }
      I_pV = base.cursor
    }
    base.cursor = v_1
    var v_4 = base.cursor
    lab6: {
      golab7: while (true) {
        lab8: {
          if (!base.in_grouping(g_v, 97, 251)) {
            break lab8
          }
          break golab7
        }
        if (base.cursor >= base.limit) {
          break lab6
        }
        base.cursor++
      }
      golab9: while (true) {
        lab10: {
          if (!base.out_grouping(g_v, 97, 251)) {
            break lab10
          }
          break golab9
        }
        if (base.cursor >= base.limit) {
          break lab6
        }
        base.cursor++
      }
      I_p1 = base.cursor
      golab11: while (true) {
        lab12: {
          if (!base.in_grouping(g_v, 97, 251)) {
            break lab12
          }
          break golab11
        }
        if (base.cursor >= base.limit) {
          break lab6
        }
        base.cursor++
      }
      golab13: while (true) {
        lab14: {
          if (!base.out_grouping(g_v, 97, 251)) {
            break lab14
          }
          break golab13
        }
        if (base.cursor >= base.limit) {
          break lab6
        }
        base.cursor++
      }
      I_p2 = base.cursor
    }
    base.cursor = v_4
    return true
  }
  function r_postlude() {
    var among_var
    while (true) {
      var v_1 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_1)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('i')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('u')) {
              return false
            }
            break
          case 3:
            if (!base.slice_from('y')) {
              return false
            }
            break
          case 4:
            if (!base.slice_from('ë')) {
              return false
            }
            break
          case 5:
            if (!base.slice_from('ï')) {
              return false
            }
            break
          case 6:
            if (!base.slice_del()) {
              return false
            }
            break
          case 7:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_RV() {
    if (!(I_pV <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_standard_suffix() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_4)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_1 = base.limit - base.cursor
        lab0: {
          base.ket = base.cursor
          if (!base.eq_s_b('ic')) {
            base.cursor = base.limit - v_1
            break lab0
          }
          base.bra = base.cursor
          lab1: {
            var v_2 = base.limit - base.cursor
            lab2: {
              if (!r_R2()) {
                break lab2
              }
              if (!base.slice_del()) {
                return false
              }
              break lab1
            }
            base.cursor = base.limit - v_2
            if (!base.slice_from('iqU')) {
              return false
            }
          }
        }
        break
      case 3:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('log')) {
          return false
        }
        break
      case 4:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('u')) {
          return false
        }
        break
      case 5:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('ent')) {
          return false
        }
        break
      case 6:
        if (!r_RV()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_3 = base.limit - base.cursor
        lab3: {
          base.ket = base.cursor
          among_var = base.find_among_b(a_2)
          if (among_var == 0) {
            base.cursor = base.limit - v_3
            break lab3
          }
          base.bra = base.cursor
          switch (among_var) {
            case 1:
              if (!r_R2()) {
                base.cursor = base.limit - v_3
                break lab3
              }
              if (!base.slice_del()) {
                return false
              }
              base.ket = base.cursor
              if (!base.eq_s_b('at')) {
                base.cursor = base.limit - v_3
                break lab3
              }
              base.bra = base.cursor
              if (!r_R2()) {
                base.cursor = base.limit - v_3
                break lab3
              }
              if (!base.slice_del()) {
                return false
              }
              break
            case 2:
              lab4: {
                var v_4 = base.limit - base.cursor
                lab5: {
                  if (!r_R2()) {
                    break lab5
                  }
                  if (!base.slice_del()) {
                    return false
                  }
                  break lab4
                }
                base.cursor = base.limit - v_4
                if (!r_R1()) {
                  base.cursor = base.limit - v_3
                  break lab3
                }
                if (!base.slice_from('eux')) {
                  return false
                }
              }
              break
            case 3:
              if (!r_R2()) {
                base.cursor = base.limit - v_3
                break lab3
              }
              if (!base.slice_del()) {
                return false
              }
              break
            case 4:
              if (!r_RV()) {
                base.cursor = base.limit - v_3
                break lab3
              }
              if (!base.slice_from('i')) {
                return false
              }
              break
          }
        }
        break
      case 7:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_5 = base.limit - base.cursor
        lab6: {
          base.ket = base.cursor
          among_var = base.find_among_b(a_3)
          if (among_var == 0) {
            base.cursor = base.limit - v_5
            break lab6
          }
          base.bra = base.cursor
          switch (among_var) {
            case 1:
              lab7: {
                var v_6 = base.limit - base.cursor
                lab8: {
                  if (!r_R2()) {
                    break lab8
                  }
                  if (!base.slice_del()) {
                    return false
                  }
                  break lab7
                }
                base.cursor = base.limit - v_6
                if (!base.slice_from('abl')) {
                  return false
                }
              }
              break
            case 2:
              lab9: {
                var v_7 = base.limit - base.cursor
                lab10: {
                  if (!r_R2()) {
                    break lab10
                  }
                  if (!base.slice_del()) {
                    return false
                  }
                  break lab9
                }
                base.cursor = base.limit - v_7
                if (!base.slice_from('iqU')) {
                  return false
                }
              }
              break
            case 3:
              if (!r_R2()) {
                base.cursor = base.limit - v_5
                break lab6
              }
              if (!base.slice_del()) {
                return false
              }
              break
          }
        }
        break
      case 8:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_8 = base.limit - base.cursor
        lab11: {
          base.ket = base.cursor
          if (!base.eq_s_b('at')) {
            base.cursor = base.limit - v_8
            break lab11
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_8
            break lab11
          }
          if (!base.slice_del()) {
            return false
          }
          base.ket = base.cursor
          if (!base.eq_s_b('ic')) {
            base.cursor = base.limit - v_8
            break lab11
          }
          base.bra = base.cursor
          lab12: {
            var v_9 = base.limit - base.cursor
            lab13: {
              if (!r_R2()) {
                break lab13
              }
              if (!base.slice_del()) {
                return false
              }
              break lab12
            }
            base.cursor = base.limit - v_9
            if (!base.slice_from('iqU')) {
              return false
            }
          }
        }
        break
      case 9:
        if (!base.slice_from('eau')) {
          return false
        }
        break
      case 10:
        if (!r_R1()) {
          return false
        }
        if (!base.slice_from('al')) {
          return false
        }
        break
      case 11:
        lab14: {
          var v_10 = base.limit - base.cursor
          lab15: {
            if (!r_R2()) {
              break lab15
            }
            if (!base.slice_del()) {
              return false
            }
            break lab14
          }
          base.cursor = base.limit - v_10
          if (!r_R1()) {
            return false
          }
          if (!base.slice_from('eux')) {
            return false
          }
        }
        break
      case 12:
        if (!r_R1()) {
          return false
        }
        if (!base.out_grouping_b(g_v, 97, 251)) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 13:
        if (!r_RV()) {
          return false
        }
        if (!base.slice_from('ant')) {
          return false
        }
        return false
      case 14:
        if (!r_RV()) {
          return false
        }
        if (!base.slice_from('ent')) {
          return false
        }
        return false
      case 15:
        var v_11 = base.limit - base.cursor
        if (!base.in_grouping_b(g_v, 97, 251)) {
          return false
        }
        if (!r_RV()) {
          return false
        }
        base.cursor = base.limit - v_11
        if (!base.slice_del()) {
          return false
        }
        return false
    }
    return true
  }
  function r_i_verb_suffix() {
    if (base.cursor < I_pV) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_pV
    base.ket = base.cursor
    if (base.find_among_b(a_5) == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    {
      var v_3 = base.limit - base.cursor
      lab0: {
        if (!base.eq_s_b('H')) {
          break lab0
        }
        base.limit_backward = v_2
        return false
      }
      base.cursor = base.limit - v_3
    }
    if (!base.out_grouping_b(g_v, 97, 251)) {
      base.limit_backward = v_2
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    base.limit_backward = v_2
    return true
  }
  function r_verb_suffix() {
    var among_var
    if (base.cursor < I_pV) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_pV
    base.ket = base.cursor
    among_var = base.find_among_b(a_6)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_R2()) {
          base.limit_backward = v_2
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_del()) {
          return false
        }
        break
      case 3:
        if (!base.slice_del()) {
          return false
        }
        var v_3 = base.limit - base.cursor
        lab0: {
          base.ket = base.cursor
          if (!base.eq_s_b('e')) {
            base.cursor = base.limit - v_3
            break lab0
          }
          base.bra = base.cursor
          if (!base.slice_del()) {
            return false
          }
        }
        break
    }
    base.limit_backward = v_2
    return true
  }
  function r_residual_suffix() {
    var among_var
    var v_1 = base.limit - base.cursor
    lab0: {
      base.ket = base.cursor
      if (!base.eq_s_b('s')) {
        base.cursor = base.limit - v_1
        break lab0
      }
      base.bra = base.cursor
      var v_2 = base.limit - base.cursor
      lab1: {
        var v_3 = base.limit - base.cursor
        lab2: {
          if (!base.eq_s_b('Hi')) {
            break lab2
          }
          break lab1
        }
        base.cursor = base.limit - v_3
        if (!base.out_grouping_b(g_keep_with_s, 97, 232)) {
          base.cursor = base.limit - v_1
          break lab0
        }
      }
      base.cursor = base.limit - v_2
      if (!base.slice_del()) {
        return false
      }
    }
    if (base.cursor < I_pV) {
      return false
    }
    var v_5 = base.limit_backward
    base.limit_backward = I_pV
    base.ket = base.cursor
    among_var = base.find_among_b(a_7)
    if (among_var == 0) {
      base.limit_backward = v_5
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_R2()) {
          base.limit_backward = v_5
          return false
        }
        lab3: {
          var v_6 = base.limit - base.cursor
          lab4: {
            if (!base.eq_s_b('s')) {
              break lab4
            }
            break lab3
          }
          base.cursor = base.limit - v_6
          if (!base.eq_s_b('t')) {
            base.limit_backward = v_5
            return false
          }
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('i')) {
          return false
        }
        break
      case 3:
        if (!base.slice_del()) {
          return false
        }
        break
    }
    base.limit_backward = v_5
    return true
  }
  function r_un_double() {
    var v_1 = base.limit - base.cursor
    if (base.find_among_b(a_8) == 0) {
      return false
    }
    base.cursor = base.limit - v_1
    base.ket = base.cursor
    if (base.cursor <= base.limit_backward) {
      return false
    }
    base.cursor--
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_un_accent() {
    {
      var v_1 = 1
      while (true) {
        lab0: {
          if (!base.out_grouping_b(g_v, 97, 251)) {
            break lab0
          }
          v_1--
          continue
        }
        break
      }
      if (v_1 > 0) {
        return false
      }
    }
    base.ket = base.cursor
    lab1: {
      var v_3 = base.limit - base.cursor
      lab2: {
        if (!base.eq_s_b('é')) {
          break lab2
        }
        break lab1
      }
      base.cursor = base.limit - v_3
      if (!base.eq_s_b('è')) {
        return false
      }
    }
    base.bra = base.cursor
    if (!base.slice_from('e')) {
      return false
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_prelude()
      base.cursor = v_1
      r_mark_regions()
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_3 = base.limit - base.cursor
      lab0: {
        lab1: {
          var v_4 = base.limit - base.cursor
          lab2: {
            var v_5 = base.limit - base.cursor
            lab3: {
              var v_6 = base.limit - base.cursor
              lab4: {
                if (!r_standard_suffix()) {
                  break lab4
                }
                break lab3
              }
              base.cursor = base.limit - v_6
              lab5: {
                if (!r_i_verb_suffix()) {
                  break lab5
                }
                break lab3
              }
              base.cursor = base.limit - v_6
              if (!r_verb_suffix()) {
                break lab2
              }
            }
            base.cursor = base.limit - v_5
            var v_7 = base.limit - base.cursor
            lab6: {
              base.ket = base.cursor
              lab7: {
                var v_8 = base.limit - base.cursor
                lab8: {
                  if (!base.eq_s_b('Y')) {
                    break lab8
                  }
                  base.bra = base.cursor
                  if (!base.slice_from('i')) {
                    return false
                  }
                  break lab7
                }
                base.cursor = base.limit - v_8
                if (!base.eq_s_b('ç')) {
                  base.cursor = base.limit - v_7
                  break lab6
                }
                base.bra = base.cursor
                if (!base.slice_from('c')) {
                  return false
                }
              }
            }
            break lab1
          }
          base.cursor = base.limit - v_4
          if (!r_residual_suffix()) {
            break lab0
          }
        }
      }
      base.cursor = base.limit - v_3
      var v_9 = base.limit - base.cursor
      r_un_double()
      base.cursor = base.limit - v_9
      var v_10 = base.limit - base.cursor
      r_un_accent()
      base.cursor = base.limit - v_10
      base.cursor = base.limit_backward
      var v_11 = base.cursor
      r_postlude()
      base.cursor = v_11
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const GermanStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['', -1, 5],
    ['U', 0, 2],
    ['Y', 0, 1],
    ['ä', 0, 3],
    ['ö', 0, 4],
    ['ü', 0, 2],
  ]
  var a_1 = [
    ['e', -1, 2],
    ['em', -1, 1],
    ['en', -1, 2],
    ['ern', -1, 1],
    ['er', -1, 1],
    ['s', -1, 3],
    ['es', 5, 2],
  ]
  var a_2 = [
    ['en', -1, 1],
    ['er', -1, 1],
    ['st', -1, 2],
    ['est', 2, 1],
  ]
  var a_3 = [
    ['ig', -1, 1],
    ['lich', -1, 1],
  ]
  var a_4 = [
    ['end', -1, 1],
    ['ig', -1, 2],
    ['ung', -1, 1],
    ['lich', -1, 3],
    ['isch', -1, 2],
    ['ik', -1, 2],
    ['heit', -1, 3],
    ['keit', -1, 4],
  ]
  var g_v = [17, 65, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 32, 8]
  var g_s_ending = [117, 30, 5]
  var g_st_ending = [117, 30, 4]
  var I_x = 0
  var I_p2 = 0
  var I_p1 = 0
  function r_prelude() {
    var v_1 = base.cursor
    while (true) {
      var v_2 = base.cursor
      lab0: {
        lab1: {
          var v_3 = base.cursor
          lab2: {
            base.bra = base.cursor
            if (!base.eq_s('ß')) {
              break lab2
            }
            base.ket = base.cursor
            if (!base.slice_from('ss')) {
              return false
            }
            break lab1
          }
          base.cursor = v_3
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
        continue
      }
      base.cursor = v_2
      break
    }
    base.cursor = v_1
    while (true) {
      var v_4 = base.cursor
      lab3: {
        golab4: while (true) {
          var v_5 = base.cursor
          lab5: {
            if (!base.in_grouping(g_v, 97, 252)) {
              break lab5
            }
            base.bra = base.cursor
            lab6: {
              var v_6 = base.cursor
              lab7: {
                if (!base.eq_s('u')) {
                  break lab7
                }
                base.ket = base.cursor
                if (!base.in_grouping(g_v, 97, 252)) {
                  break lab7
                }
                if (!base.slice_from('U')) {
                  return false
                }
                break lab6
              }
              base.cursor = v_6
              if (!base.eq_s('y')) {
                break lab5
              }
              base.ket = base.cursor
              if (!base.in_grouping(g_v, 97, 252)) {
                break lab5
              }
              if (!base.slice_from('Y')) {
                return false
              }
            }
            base.cursor = v_5
            break golab4
          }
          base.cursor = v_5
          if (base.cursor >= base.limit) {
            break lab3
          }
          base.cursor++
        }
        continue
      }
      base.cursor = v_4
      break
    }
    return true
  }
  function r_mark_regions() {
    I_p1 = base.limit
    I_p2 = base.limit
    var v_1 = base.cursor
    {
      var c1 = base.cursor + 3
      if (c1 > base.limit) {
        return false
      }
      base.cursor = c1
    }
    I_x = base.cursor
    base.cursor = v_1
    golab0: while (true) {
      lab1: {
        if (!base.in_grouping(g_v, 97, 252)) {
          break lab1
        }
        break golab0
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab2: while (true) {
      lab3: {
        if (!base.out_grouping(g_v, 97, 252)) {
          break lab3
        }
        break golab2
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p1 = base.cursor
    lab4: {
      if (!(I_p1 < I_x)) {
        break lab4
      }
      I_p1 = I_x
    }
    golab5: while (true) {
      lab6: {
        if (!base.in_grouping(g_v, 97, 252)) {
          break lab6
        }
        break golab5
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab7: while (true) {
      lab8: {
        if (!base.out_grouping(g_v, 97, 252)) {
          break lab8
        }
        break golab7
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p2 = base.cursor
    return true
  }
  function r_postlude() {
    var among_var
    while (true) {
      var v_1 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_0)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('y')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('u')) {
              return false
            }
            break
          case 3:
            if (!base.slice_from('a')) {
              return false
            }
            break
          case 4:
            if (!base.slice_from('o')) {
              return false
            }
            break
          case 5:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_standard_suffix() {
    var among_var
    var v_1 = base.limit - base.cursor
    lab0: {
      base.ket = base.cursor
      among_var = base.find_among_b(a_1)
      if (among_var == 0) {
        break lab0
      }
      base.bra = base.cursor
      if (!r_R1()) {
        break lab0
      }
      switch (among_var) {
        case 1:
          if (!base.slice_del()) {
            return false
          }
          break
        case 2:
          if (!base.slice_del()) {
            return false
          }
          var v_2 = base.limit - base.cursor
          lab1: {
            base.ket = base.cursor
            if (!base.eq_s_b('s')) {
              base.cursor = base.limit - v_2
              break lab1
            }
            base.bra = base.cursor
            if (!base.eq_s_b('nis')) {
              base.cursor = base.limit - v_2
              break lab1
            }
            if (!base.slice_del()) {
              return false
            }
          }
          break
        case 3:
          if (!base.in_grouping_b(g_s_ending, 98, 116)) {
            break lab0
          }
          if (!base.slice_del()) {
            return false
          }
          break
      }
    }
    base.cursor = base.limit - v_1
    var v_3 = base.limit - base.cursor
    lab2: {
      base.ket = base.cursor
      among_var = base.find_among_b(a_2)
      if (among_var == 0) {
        break lab2
      }
      base.bra = base.cursor
      if (!r_R1()) {
        break lab2
      }
      switch (among_var) {
        case 1:
          if (!base.slice_del()) {
            return false
          }
          break
        case 2:
          if (!base.in_grouping_b(g_st_ending, 98, 116)) {
            break lab2
          }
          {
            var c1 = base.cursor - 3
            if (c1 < base.limit_backward) {
              break lab2
            }
            base.cursor = c1
          }
          if (!base.slice_del()) {
            return false
          }
          break
      }
    }
    base.cursor = base.limit - v_3
    var v_4 = base.limit - base.cursor
    lab3: {
      base.ket = base.cursor
      among_var = base.find_among_b(a_4)
      if (among_var == 0) {
        break lab3
      }
      base.bra = base.cursor
      if (!r_R2()) {
        break lab3
      }
      switch (among_var) {
        case 1:
          if (!base.slice_del()) {
            return false
          }
          var v_5 = base.limit - base.cursor
          lab4: {
            base.ket = base.cursor
            if (!base.eq_s_b('ig')) {
              base.cursor = base.limit - v_5
              break lab4
            }
            base.bra = base.cursor
            {
              var v_6 = base.limit - base.cursor
              lab5: {
                if (!base.eq_s_b('e')) {
                  break lab5
                }
                base.cursor = base.limit - v_5
                break lab4
              }
              base.cursor = base.limit - v_6
            }
            if (!r_R2()) {
              base.cursor = base.limit - v_5
              break lab4
            }
            if (!base.slice_del()) {
              return false
            }
          }
          break
        case 2:
          {
            var v_7 = base.limit - base.cursor
            lab6: {
              if (!base.eq_s_b('e')) {
                break lab6
              }
              break lab3
            }
            base.cursor = base.limit - v_7
          }
          if (!base.slice_del()) {
            return false
          }
          break
        case 3:
          if (!base.slice_del()) {
            return false
          }
          var v_8 = base.limit - base.cursor
          lab7: {
            base.ket = base.cursor
            lab8: {
              var v_9 = base.limit - base.cursor
              lab9: {
                if (!base.eq_s_b('er')) {
                  break lab9
                }
                break lab8
              }
              base.cursor = base.limit - v_9
              if (!base.eq_s_b('en')) {
                base.cursor = base.limit - v_8
                break lab7
              }
            }
            base.bra = base.cursor
            if (!r_R1()) {
              base.cursor = base.limit - v_8
              break lab7
            }
            if (!base.slice_del()) {
              return false
            }
          }
          break
        case 4:
          if (!base.slice_del()) {
            return false
          }
          var v_10 = base.limit - base.cursor
          lab10: {
            base.ket = base.cursor
            if (base.find_among_b(a_3) == 0) {
              base.cursor = base.limit - v_10
              break lab10
            }
            base.bra = base.cursor
            if (!r_R2()) {
              base.cursor = base.limit - v_10
              break lab10
            }
            if (!base.slice_del()) {
              return false
            }
          }
          break
      }
    }
    base.cursor = base.limit - v_4
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_prelude()
      base.cursor = v_1
      var v_2 = base.cursor
      r_mark_regions()
      base.cursor = v_2
      base.limit_backward = base.cursor
      base.cursor = base.limit
      r_standard_suffix()
      base.cursor = base.limit_backward
      var v_4 = base.cursor
      r_postlude()
      base.cursor = v_4
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const HungarianStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['cs', -1, -1],
    ['dzs', -1, -1],
    ['gy', -1, -1],
    ['ly', -1, -1],
    ['ny', -1, -1],
    ['sz', -1, -1],
    ['ty', -1, -1],
    ['zs', -1, -1],
  ]
  var a_1 = [
    ['á', -1, 1],
    ['é', -1, 2],
  ]
  var a_2 = [
    ['bb', -1, -1],
    ['cc', -1, -1],
    ['dd', -1, -1],
    ['ff', -1, -1],
    ['gg', -1, -1],
    ['jj', -1, -1],
    ['kk', -1, -1],
    ['ll', -1, -1],
    ['mm', -1, -1],
    ['nn', -1, -1],
    ['pp', -1, -1],
    ['rr', -1, -1],
    ['ccs', -1, -1],
    ['ss', -1, -1],
    ['zzs', -1, -1],
    ['tt', -1, -1],
    ['vv', -1, -1],
    ['ggy', -1, -1],
    ['lly', -1, -1],
    ['nny', -1, -1],
    ['tty', -1, -1],
    ['ssz', -1, -1],
    ['zz', -1, -1],
  ]
  var a_3 = [
    ['al', -1, 1],
    ['el', -1, 1],
  ]
  var a_4 = [
    ['ba', -1, -1],
    ['ra', -1, -1],
    ['be', -1, -1],
    ['re', -1, -1],
    ['ig', -1, -1],
    ['nak', -1, -1],
    ['nek', -1, -1],
    ['val', -1, -1],
    ['vel', -1, -1],
    ['ul', -1, -1],
    ['nál', -1, -1],
    ['nél', -1, -1],
    ['ból', -1, -1],
    ['ról', -1, -1],
    ['tól', -1, -1],
    ['ül', -1, -1],
    ['ből', -1, -1],
    ['ről', -1, -1],
    ['től', -1, -1],
    ['n', -1, -1],
    ['an', 19, -1],
    ['ban', 20, -1],
    ['en', 19, -1],
    ['ben', 22, -1],
    ['képpen', 22, -1],
    ['on', 19, -1],
    ['ön', 19, -1],
    ['képp', -1, -1],
    ['kor', -1, -1],
    ['t', -1, -1],
    ['at', 29, -1],
    ['et', 29, -1],
    ['ként', 29, -1],
    ['anként', 32, -1],
    ['enként', 32, -1],
    ['onként', 32, -1],
    ['ot', 29, -1],
    ['ért', 29, -1],
    ['öt', 29, -1],
    ['hez', -1, -1],
    ['hoz', -1, -1],
    ['höz', -1, -1],
    ['vá', -1, -1],
    ['vé', -1, -1],
  ]
  var a_5 = [
    ['án', -1, 2],
    ['én', -1, 1],
    ['ánként', -1, 2],
  ]
  var a_6 = [
    ['stul', -1, 1],
    ['astul', 0, 1],
    ['ástul', 0, 2],
    ['stül', -1, 1],
    ['estül', 3, 1],
    ['éstül', 3, 3],
  ]
  var a_7 = [
    ['á', -1, 1],
    ['é', -1, 1],
  ]
  var a_8 = [
    ['k', -1, 3],
    ['ak', 0, 3],
    ['ek', 0, 3],
    ['ok', 0, 3],
    ['ák', 0, 1],
    ['ék', 0, 2],
    ['ök', 0, 3],
  ]
  var a_9 = [
    ['éi', -1, 1],
    ['áéi', 0, 3],
    ['ééi', 0, 2],
    ['é', -1, 1],
    ['ké', 3, 1],
    ['aké', 4, 1],
    ['eké', 4, 1],
    ['oké', 4, 1],
    ['áké', 4, 3],
    ['éké', 4, 2],
    ['öké', 4, 1],
    ['éé', 3, 2],
  ]
  var a_10 = [
    ['a', -1, 1],
    ['ja', 0, 1],
    ['d', -1, 1],
    ['ad', 2, 1],
    ['ed', 2, 1],
    ['od', 2, 1],
    ['ád', 2, 2],
    ['éd', 2, 3],
    ['öd', 2, 1],
    ['e', -1, 1],
    ['je', 9, 1],
    ['nk', -1, 1],
    ['unk', 11, 1],
    ['ánk', 11, 2],
    ['énk', 11, 3],
    ['ünk', 11, 1],
    ['uk', -1, 1],
    ['juk', 16, 1],
    ['ájuk', 17, 2],
    ['ük', -1, 1],
    ['jük', 19, 1],
    ['éjük', 20, 3],
    ['m', -1, 1],
    ['am', 22, 1],
    ['em', 22, 1],
    ['om', 22, 1],
    ['ám', 22, 2],
    ['ém', 22, 3],
    ['o', -1, 1],
    ['á', -1, 2],
    ['é', -1, 3],
  ]
  var a_11 = [
    ['id', -1, 1],
    ['aid', 0, 1],
    ['jaid', 1, 1],
    ['eid', 0, 1],
    ['jeid', 3, 1],
    ['áid', 0, 2],
    ['éid', 0, 3],
    ['i', -1, 1],
    ['ai', 7, 1],
    ['jai', 8, 1],
    ['ei', 7, 1],
    ['jei', 10, 1],
    ['ái', 7, 2],
    ['éi', 7, 3],
    ['itek', -1, 1],
    ['eitek', 14, 1],
    ['jeitek', 15, 1],
    ['éitek', 14, 3],
    ['ik', -1, 1],
    ['aik', 18, 1],
    ['jaik', 19, 1],
    ['eik', 18, 1],
    ['jeik', 21, 1],
    ['áik', 18, 2],
    ['éik', 18, 3],
    ['ink', -1, 1],
    ['aink', 25, 1],
    ['jaink', 26, 1],
    ['eink', 25, 1],
    ['jeink', 28, 1],
    ['áink', 25, 2],
    ['éink', 25, 3],
    ['aitok', -1, 1],
    ['jaitok', 32, 1],
    ['áitok', -1, 2],
    ['im', -1, 1],
    ['aim', 35, 1],
    ['jaim', 36, 1],
    ['eim', 35, 1],
    ['jeim', 38, 1],
    ['áim', 35, 2],
    ['éim', 35, 3],
  ]
  var g_v = [
    17, 65, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 17, 36, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    1, 0, 0, 0, 1,
  ]
  var I_p1 = 0
  function r_mark_regions() {
    I_p1 = base.limit
    lab0: {
      var v_1 = base.cursor
      lab1: {
        if (!base.in_grouping(g_v, 97, 369)) {
          break lab1
        }
        golab2: while (true) {
          var v_2 = base.cursor
          lab3: {
            if (!base.out_grouping(g_v, 97, 369)) {
              break lab3
            }
            base.cursor = v_2
            break golab2
          }
          base.cursor = v_2
          if (base.cursor >= base.limit) {
            break lab1
          }
          base.cursor++
        }
        lab4: {
          var v_3 = base.cursor
          lab5: {
            if (base.find_among(a_0) == 0) {
              break lab5
            }
            break lab4
          }
          base.cursor = v_3
          if (base.cursor >= base.limit) {
            break lab1
          }
          base.cursor++
        }
        I_p1 = base.cursor
        break lab0
      }
      base.cursor = v_1
      if (!base.out_grouping(g_v, 97, 369)) {
        return false
      }
      golab6: while (true) {
        lab7: {
          if (!base.in_grouping(g_v, 97, 369)) {
            break lab7
          }
          break golab6
        }
        if (base.cursor >= base.limit) {
          return false
        }
        base.cursor++
      }
      I_p1 = base.cursor
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_v_ending() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_1)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_from('a')) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('e')) {
          return false
        }
        break
    }
    return true
  }
  function r_double() {
    var v_1 = base.limit - base.cursor
    if (base.find_among_b(a_2) == 0) {
      return false
    }
    base.cursor = base.limit - v_1
    return true
  }
  function r_undouble() {
    if (base.cursor <= base.limit_backward) {
      return false
    }
    base.cursor--
    base.ket = base.cursor
    {
      var c1 = base.cursor - 1
      if (c1 < base.limit_backward) {
        return false
      }
      base.cursor = c1
    }
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_instrum() {
    base.ket = base.cursor
    if (base.find_among_b(a_3) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    if (!r_double()) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    if (!r_undouble()) {
      return false
    }
    return true
  }
  function r_case() {
    base.ket = base.cursor
    if (base.find_among_b(a_4) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    if (!r_v_ending()) {
      return false
    }
    return true
  }
  function r_case_special() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_5)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_from('e')) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('a')) {
          return false
        }
        break
    }
    return true
  }
  function r_case_other() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_6)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('a')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('e')) {
          return false
        }
        break
    }
    return true
  }
  function r_factive() {
    base.ket = base.cursor
    if (base.find_among_b(a_7) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    if (!r_double()) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    if (!r_undouble()) {
      return false
    }
    return true
  }
  function r_plural() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_8)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_from('a')) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('e')) {
          return false
        }
        break
      case 3:
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_owned() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_9)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('e')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('a')) {
          return false
        }
        break
    }
    return true
  }
  function r_sing_owner() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_10)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('a')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('e')) {
          return false
        }
        break
    }
    return true
  }
  function r_plur_owner() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_11)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('a')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('e')) {
          return false
        }
        break
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_mark_regions()
      base.cursor = v_1
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_2 = base.limit - base.cursor
      r_instrum()
      base.cursor = base.limit - v_2
      var v_3 = base.limit - base.cursor
      r_case()
      base.cursor = base.limit - v_3
      var v_4 = base.limit - base.cursor
      r_case_special()
      base.cursor = base.limit - v_4
      var v_5 = base.limit - base.cursor
      r_case_other()
      base.cursor = base.limit - v_5
      var v_6 = base.limit - base.cursor
      r_factive()
      base.cursor = base.limit - v_6
      var v_7 = base.limit - base.cursor
      r_owned()
      base.cursor = base.limit - v_7
      var v_8 = base.limit - base.cursor
      r_sing_owner()
      base.cursor = base.limit - v_8
      var v_9 = base.limit - base.cursor
      r_plur_owner()
      base.cursor = base.limit - v_9
      var v_10 = base.limit - base.cursor
      r_plural()
      base.cursor = base.limit - v_10
      base.cursor = base.limit_backward
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const ItalianStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['', -1, 7],
    ['qu', 0, 6],
    ['á', 0, 1],
    ['é', 0, 2],
    ['í', 0, 3],
    ['ó', 0, 4],
    ['ú', 0, 5],
  ]
  var a_1 = [
    ['', -1, 3],
    ['I', 0, 1],
    ['U', 0, 2],
  ]
  var a_2 = [
    ['la', -1, -1],
    ['cela', 0, -1],
    ['gliela', 0, -1],
    ['mela', 0, -1],
    ['tela', 0, -1],
    ['vela', 0, -1],
    ['le', -1, -1],
    ['cele', 6, -1],
    ['gliele', 6, -1],
    ['mele', 6, -1],
    ['tele', 6, -1],
    ['vele', 6, -1],
    ['ne', -1, -1],
    ['cene', 12, -1],
    ['gliene', 12, -1],
    ['mene', 12, -1],
    ['sene', 12, -1],
    ['tene', 12, -1],
    ['vene', 12, -1],
    ['ci', -1, -1],
    ['li', -1, -1],
    ['celi', 20, -1],
    ['glieli', 20, -1],
    ['meli', 20, -1],
    ['teli', 20, -1],
    ['veli', 20, -1],
    ['gli', 20, -1],
    ['mi', -1, -1],
    ['si', -1, -1],
    ['ti', -1, -1],
    ['vi', -1, -1],
    ['lo', -1, -1],
    ['celo', 31, -1],
    ['glielo', 31, -1],
    ['melo', 31, -1],
    ['telo', 31, -1],
    ['velo', 31, -1],
  ]
  var a_3 = [
    ['ando', -1, 1],
    ['endo', -1, 1],
    ['ar', -1, 2],
    ['er', -1, 2],
    ['ir', -1, 2],
  ]
  var a_4 = [
    ['ic', -1, -1],
    ['abil', -1, -1],
    ['os', -1, -1],
    ['iv', -1, 1],
  ]
  var a_5 = [
    ['ic', -1, 1],
    ['abil', -1, 1],
    ['iv', -1, 1],
  ]
  var a_6 = [
    ['ica', -1, 1],
    ['logia', -1, 3],
    ['osa', -1, 1],
    ['ista', -1, 1],
    ['iva', -1, 9],
    ['anza', -1, 1],
    ['enza', -1, 5],
    ['ice', -1, 1],
    ['atrice', 7, 1],
    ['iche', -1, 1],
    ['logie', -1, 3],
    ['abile', -1, 1],
    ['ibile', -1, 1],
    ['usione', -1, 4],
    ['azione', -1, 2],
    ['uzione', -1, 4],
    ['atore', -1, 2],
    ['ose', -1, 1],
    ['ante', -1, 1],
    ['mente', -1, 1],
    ['amente', 19, 7],
    ['iste', -1, 1],
    ['ive', -1, 9],
    ['anze', -1, 1],
    ['enze', -1, 5],
    ['ici', -1, 1],
    ['atrici', 25, 1],
    ['ichi', -1, 1],
    ['abili', -1, 1],
    ['ibili', -1, 1],
    ['ismi', -1, 1],
    ['usioni', -1, 4],
    ['azioni', -1, 2],
    ['uzioni', -1, 4],
    ['atori', -1, 2],
    ['osi', -1, 1],
    ['anti', -1, 1],
    ['amenti', -1, 6],
    ['imenti', -1, 6],
    ['isti', -1, 1],
    ['ivi', -1, 9],
    ['ico', -1, 1],
    ['ismo', -1, 1],
    ['oso', -1, 1],
    ['amento', -1, 6],
    ['imento', -1, 6],
    ['ivo', -1, 9],
    ['ità', -1, 8],
    ['istà', -1, 1],
    ['istè', -1, 1],
    ['istì', -1, 1],
  ]
  var a_7 = [
    ['isca', -1, 1],
    ['enda', -1, 1],
    ['ata', -1, 1],
    ['ita', -1, 1],
    ['uta', -1, 1],
    ['ava', -1, 1],
    ['eva', -1, 1],
    ['iva', -1, 1],
    ['erebbe', -1, 1],
    ['irebbe', -1, 1],
    ['isce', -1, 1],
    ['ende', -1, 1],
    ['are', -1, 1],
    ['ere', -1, 1],
    ['ire', -1, 1],
    ['asse', -1, 1],
    ['ate', -1, 1],
    ['avate', 16, 1],
    ['evate', 16, 1],
    ['ivate', 16, 1],
    ['ete', -1, 1],
    ['erete', 20, 1],
    ['irete', 20, 1],
    ['ite', -1, 1],
    ['ereste', -1, 1],
    ['ireste', -1, 1],
    ['ute', -1, 1],
    ['erai', -1, 1],
    ['irai', -1, 1],
    ['isci', -1, 1],
    ['endi', -1, 1],
    ['erei', -1, 1],
    ['irei', -1, 1],
    ['assi', -1, 1],
    ['ati', -1, 1],
    ['iti', -1, 1],
    ['eresti', -1, 1],
    ['iresti', -1, 1],
    ['uti', -1, 1],
    ['avi', -1, 1],
    ['evi', -1, 1],
    ['ivi', -1, 1],
    ['isco', -1, 1],
    ['ando', -1, 1],
    ['endo', -1, 1],
    ['Yamo', -1, 1],
    ['iamo', -1, 1],
    ['avamo', -1, 1],
    ['evamo', -1, 1],
    ['ivamo', -1, 1],
    ['eremo', -1, 1],
    ['iremo', -1, 1],
    ['assimo', -1, 1],
    ['ammo', -1, 1],
    ['emmo', -1, 1],
    ['eremmo', 54, 1],
    ['iremmo', 54, 1],
    ['immo', -1, 1],
    ['ano', -1, 1],
    ['iscano', 58, 1],
    ['avano', 58, 1],
    ['evano', 58, 1],
    ['ivano', 58, 1],
    ['eranno', -1, 1],
    ['iranno', -1, 1],
    ['ono', -1, 1],
    ['iscono', 65, 1],
    ['arono', 65, 1],
    ['erono', 65, 1],
    ['irono', 65, 1],
    ['erebbero', -1, 1],
    ['irebbero', -1, 1],
    ['assero', -1, 1],
    ['essero', -1, 1],
    ['issero', -1, 1],
    ['ato', -1, 1],
    ['ito', -1, 1],
    ['uto', -1, 1],
    ['avo', -1, 1],
    ['evo', -1, 1],
    ['ivo', -1, 1],
    ['ar', -1, 1],
    ['ir', -1, 1],
    ['erà', -1, 1],
    ['irà', -1, 1],
    ['erò', -1, 1],
    ['irò', -1, 1],
  ]
  var g_v = [17, 65, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 128, 8, 2, 1]
  var g_AEIO = [17, 65, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 128, 8, 2]
  var g_CG = [17]
  var I_p2 = 0
  var I_p1 = 0
  var I_pV = 0
  function r_prelude() {
    var among_var
    var v_1 = base.cursor
    while (true) {
      var v_2 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_0)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('à')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('è')) {
              return false
            }
            break
          case 3:
            if (!base.slice_from('ì')) {
              return false
            }
            break
          case 4:
            if (!base.slice_from('ò')) {
              return false
            }
            break
          case 5:
            if (!base.slice_from('ù')) {
              return false
            }
            break
          case 6:
            if (!base.slice_from('qU')) {
              return false
            }
            break
          case 7:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_2
      break
    }
    base.cursor = v_1
    while (true) {
      var v_3 = base.cursor
      lab1: {
        golab2: while (true) {
          var v_4 = base.cursor
          lab3: {
            if (!base.in_grouping(g_v, 97, 249)) {
              break lab3
            }
            base.bra = base.cursor
            lab4: {
              var v_5 = base.cursor
              lab5: {
                if (!base.eq_s('u')) {
                  break lab5
                }
                base.ket = base.cursor
                if (!base.in_grouping(g_v, 97, 249)) {
                  break lab5
                }
                if (!base.slice_from('U')) {
                  return false
                }
                break lab4
              }
              base.cursor = v_5
              if (!base.eq_s('i')) {
                break lab3
              }
              base.ket = base.cursor
              if (!base.in_grouping(g_v, 97, 249)) {
                break lab3
              }
              if (!base.slice_from('I')) {
                return false
              }
            }
            base.cursor = v_4
            break golab2
          }
          base.cursor = v_4
          if (base.cursor >= base.limit) {
            break lab1
          }
          base.cursor++
        }
        continue
      }
      base.cursor = v_3
      break
    }
    return true
  }
  function r_mark_regions() {
    I_pV = base.limit
    I_p1 = base.limit
    I_p2 = base.limit
    var v_1 = base.cursor
    lab0: {
      lab1: {
        var v_2 = base.cursor
        lab2: {
          if (!base.in_grouping(g_v, 97, 249)) {
            break lab2
          }
          lab3: {
            var v_3 = base.cursor
            lab4: {
              if (!base.out_grouping(g_v, 97, 249)) {
                break lab4
              }
              golab5: while (true) {
                lab6: {
                  if (!base.in_grouping(g_v, 97, 249)) {
                    break lab6
                  }
                  break golab5
                }
                if (base.cursor >= base.limit) {
                  break lab4
                }
                base.cursor++
              }
              break lab3
            }
            base.cursor = v_3
            if (!base.in_grouping(g_v, 97, 249)) {
              break lab2
            }
            golab7: while (true) {
              lab8: {
                if (!base.out_grouping(g_v, 97, 249)) {
                  break lab8
                }
                break golab7
              }
              if (base.cursor >= base.limit) {
                break lab2
              }
              base.cursor++
            }
          }
          break lab1
        }
        base.cursor = v_2
        if (!base.out_grouping(g_v, 97, 249)) {
          break lab0
        }
        lab9: {
          var v_6 = base.cursor
          lab10: {
            if (!base.out_grouping(g_v, 97, 249)) {
              break lab10
            }
            golab11: while (true) {
              lab12: {
                if (!base.in_grouping(g_v, 97, 249)) {
                  break lab12
                }
                break golab11
              }
              if (base.cursor >= base.limit) {
                break lab10
              }
              base.cursor++
            }
            break lab9
          }
          base.cursor = v_6
          if (!base.in_grouping(g_v, 97, 249)) {
            break lab0
          }
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
      }
      I_pV = base.cursor
    }
    base.cursor = v_1
    var v_8 = base.cursor
    lab13: {
      golab14: while (true) {
        lab15: {
          if (!base.in_grouping(g_v, 97, 249)) {
            break lab15
          }
          break golab14
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      golab16: while (true) {
        lab17: {
          if (!base.out_grouping(g_v, 97, 249)) {
            break lab17
          }
          break golab16
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      I_p1 = base.cursor
      golab18: while (true) {
        lab19: {
          if (!base.in_grouping(g_v, 97, 249)) {
            break lab19
          }
          break golab18
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      golab20: while (true) {
        lab21: {
          if (!base.out_grouping(g_v, 97, 249)) {
            break lab21
          }
          break golab20
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      I_p2 = base.cursor
    }
    base.cursor = v_8
    return true
  }
  function r_postlude() {
    var among_var
    while (true) {
      var v_1 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_1)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('i')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('u')) {
              return false
            }
            break
          case 3:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_RV() {
    if (!(I_pV <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_attached_pronoun() {
    var among_var
    base.ket = base.cursor
    if (base.find_among_b(a_2) == 0) {
      return false
    }
    base.bra = base.cursor
    among_var = base.find_among_b(a_3)
    if (among_var == 0) {
      return false
    }
    if (!r_RV()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('e')) {
          return false
        }
        break
    }
    return true
  }
  function r_standard_suffix() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_6)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_1 = base.limit - base.cursor
        lab0: {
          base.ket = base.cursor
          if (!base.eq_s_b('ic')) {
            base.cursor = base.limit - v_1
            break lab0
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_1
            break lab0
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
      case 3:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('log')) {
          return false
        }
        break
      case 4:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('u')) {
          return false
        }
        break
      case 5:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('ente')) {
          return false
        }
        break
      case 6:
        if (!r_RV()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 7:
        if (!r_R1()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_2 = base.limit - base.cursor
        lab1: {
          base.ket = base.cursor
          among_var = base.find_among_b(a_4)
          if (among_var == 0) {
            base.cursor = base.limit - v_2
            break lab1
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_2
            break lab1
          }
          if (!base.slice_del()) {
            return false
          }
          switch (among_var) {
            case 1:
              base.ket = base.cursor
              if (!base.eq_s_b('at')) {
                base.cursor = base.limit - v_2
                break lab1
              }
              base.bra = base.cursor
              if (!r_R2()) {
                base.cursor = base.limit - v_2
                break lab1
              }
              if (!base.slice_del()) {
                return false
              }
              break
          }
        }
        break
      case 8:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_3 = base.limit - base.cursor
        lab2: {
          base.ket = base.cursor
          if (base.find_among_b(a_5) == 0) {
            base.cursor = base.limit - v_3
            break lab2
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_3
            break lab2
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
      case 9:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_4 = base.limit - base.cursor
        lab3: {
          base.ket = base.cursor
          if (!base.eq_s_b('at')) {
            base.cursor = base.limit - v_4
            break lab3
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_4
            break lab3
          }
          if (!base.slice_del()) {
            return false
          }
          base.ket = base.cursor
          if (!base.eq_s_b('ic')) {
            base.cursor = base.limit - v_4
            break lab3
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_4
            break lab3
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
    }
    return true
  }
  function r_verb_suffix() {
    if (base.cursor < I_pV) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_pV
    base.ket = base.cursor
    if (base.find_among_b(a_7) == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    base.limit_backward = v_2
    return true
  }
  function r_vowel_suffix() {
    var v_1 = base.limit - base.cursor
    lab0: {
      base.ket = base.cursor
      if (!base.in_grouping_b(g_AEIO, 97, 242)) {
        base.cursor = base.limit - v_1
        break lab0
      }
      base.bra = base.cursor
      if (!r_RV()) {
        base.cursor = base.limit - v_1
        break lab0
      }
      if (!base.slice_del()) {
        return false
      }
      base.ket = base.cursor
      if (!base.eq_s_b('i')) {
        base.cursor = base.limit - v_1
        break lab0
      }
      base.bra = base.cursor
      if (!r_RV()) {
        base.cursor = base.limit - v_1
        break lab0
      }
      if (!base.slice_del()) {
        return false
      }
    }
    var v_2 = base.limit - base.cursor
    lab1: {
      base.ket = base.cursor
      if (!base.eq_s_b('h')) {
        base.cursor = base.limit - v_2
        break lab1
      }
      base.bra = base.cursor
      if (!base.in_grouping_b(g_CG, 99, 103)) {
        base.cursor = base.limit - v_2
        break lab1
      }
      if (!r_RV()) {
        base.cursor = base.limit - v_2
        break lab1
      }
      if (!base.slice_del()) {
        return false
      }
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_prelude()
      base.cursor = v_1
      r_mark_regions()
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_3 = base.limit - base.cursor
      r_attached_pronoun()
      base.cursor = base.limit - v_3
      var v_4 = base.limit - base.cursor
      lab0: {
        lab1: {
          var v_5 = base.limit - base.cursor
          lab2: {
            if (!r_standard_suffix()) {
              break lab2
            }
            break lab1
          }
          base.cursor = base.limit - v_5
          if (!r_verb_suffix()) {
            break lab0
          }
        }
      }
      base.cursor = base.limit - v_4
      var v_6 = base.limit - base.cursor
      r_vowel_suffix()
      base.cursor = base.limit - v_6
      base.cursor = base.limit_backward
      var v_7 = base.cursor
      r_postlude()
      base.cursor = v_7
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const NorwegianStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['a', -1, 1],
    ['e', -1, 1],
    ['ede', 1, 1],
    ['ande', 1, 1],
    ['ende', 1, 1],
    ['ane', 1, 1],
    ['ene', 1, 1],
    ['hetene', 6, 1],
    ['erte', 1, 3],
    ['en', -1, 1],
    ['heten', 9, 1],
    ['ar', -1, 1],
    ['er', -1, 1],
    ['heter', 12, 1],
    ['s', -1, 2],
    ['as', 14, 1],
    ['es', 14, 1],
    ['edes', 16, 1],
    ['endes', 16, 1],
    ['enes', 16, 1],
    ['hetenes', 19, 1],
    ['ens', 14, 1],
    ['hetens', 21, 1],
    ['ers', 14, 1],
    ['ets', 14, 1],
    ['et', -1, 1],
    ['het', 25, 1],
    ['ert', -1, 3],
    ['ast', -1, 1],
  ]
  var a_1 = [
    ['dt', -1, -1],
    ['vt', -1, -1],
  ]
  var a_2 = [
    ['leg', -1, 1],
    ['eleg', 0, 1],
    ['ig', -1, 1],
    ['eig', 2, 1],
    ['lig', 2, 1],
    ['elig', 4, 1],
    ['els', -1, 1],
    ['lov', -1, 1],
    ['elov', 7, 1],
    ['slov', 7, 1],
    ['hetslov', 9, 1],
  ]
  var g_v = [17, 65, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 48, 0, 128]
  var g_s_ending = [119, 125, 149, 1]
  var I_x = 0
  var I_p1 = 0
  function r_mark_regions() {
    I_p1 = base.limit
    var v_1 = base.cursor
    {
      var c1 = base.cursor + 3
      if (c1 > base.limit) {
        return false
      }
      base.cursor = c1
    }
    I_x = base.cursor
    base.cursor = v_1
    golab0: while (true) {
      var v_2 = base.cursor
      lab1: {
        if (!base.in_grouping(g_v, 97, 248)) {
          break lab1
        }
        base.cursor = v_2
        break golab0
      }
      base.cursor = v_2
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab2: while (true) {
      lab3: {
        if (!base.out_grouping(g_v, 97, 248)) {
          break lab3
        }
        break golab2
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p1 = base.cursor
    lab4: {
      if (!(I_p1 < I_x)) {
        break lab4
      }
      I_p1 = I_x
    }
    return true
  }
  function r_main_suffix() {
    var among_var
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    among_var = base.find_among_b(a_0)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        lab0: {
          var v_3 = base.limit - base.cursor
          lab1: {
            if (!base.in_grouping_b(g_s_ending, 98, 122)) {
              break lab1
            }
            break lab0
          }
          base.cursor = base.limit - v_3
          if (!base.eq_s_b('k')) {
            return false
          }
          if (!base.out_grouping_b(g_v, 97, 248)) {
            return false
          }
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('er')) {
          return false
        }
        break
    }
    return true
  }
  function r_consonant_pair() {
    var v_1 = base.limit - base.cursor
    if (base.cursor < I_p1) {
      return false
    }
    var v_3 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    if (base.find_among_b(a_1) == 0) {
      base.limit_backward = v_3
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_3
    base.cursor = base.limit - v_1
    if (base.cursor <= base.limit_backward) {
      return false
    }
    base.cursor--
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_other_suffix() {
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    if (base.find_among_b(a_2) == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_mark_regions()
      base.cursor = v_1
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_2 = base.limit - base.cursor
      r_main_suffix()
      base.cursor = base.limit - v_2
      var v_3 = base.limit - base.cursor
      r_consonant_pair()
      base.cursor = base.limit - v_3
      var v_4 = base.limit - base.cursor
      r_other_suffix()
      base.cursor = base.limit - v_4
      base.cursor = base.limit_backward
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const PortugueseStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['', -1, 3],
    ['ã', 0, 1],
    ['õ', 0, 2],
  ]
  var a_1 = [
    ['', -1, 3],
    ['a~', 0, 1],
    ['o~', 0, 2],
  ]
  var a_2 = [
    ['ic', -1, -1],
    ['ad', -1, -1],
    ['os', -1, -1],
    ['iv', -1, 1],
  ]
  var a_3 = [
    ['ante', -1, 1],
    ['avel', -1, 1],
    ['ível', -1, 1],
  ]
  var a_4 = [
    ['ic', -1, 1],
    ['abil', -1, 1],
    ['iv', -1, 1],
  ]
  var a_5 = [
    ['ica', -1, 1],
    ['ância', -1, 1],
    ['ência', -1, 4],
    ['logia', -1, 2],
    ['ira', -1, 9],
    ['adora', -1, 1],
    ['osa', -1, 1],
    ['ista', -1, 1],
    ['iva', -1, 8],
    ['eza', -1, 1],
    ['idade', -1, 7],
    ['ante', -1, 1],
    ['mente', -1, 6],
    ['amente', 12, 5],
    ['ável', -1, 1],
    ['ível', -1, 1],
    ['ico', -1, 1],
    ['ismo', -1, 1],
    ['oso', -1, 1],
    ['amento', -1, 1],
    ['imento', -1, 1],
    ['ivo', -1, 8],
    ['aça~o', -1, 1],
    ['uça~o', -1, 3],
    ['ador', -1, 1],
    ['icas', -1, 1],
    ['ências', -1, 4],
    ['logias', -1, 2],
    ['iras', -1, 9],
    ['adoras', -1, 1],
    ['osas', -1, 1],
    ['istas', -1, 1],
    ['ivas', -1, 8],
    ['ezas', -1, 1],
    ['idades', -1, 7],
    ['adores', -1, 1],
    ['antes', -1, 1],
    ['aço~es', -1, 1],
    ['uço~es', -1, 3],
    ['icos', -1, 1],
    ['ismos', -1, 1],
    ['osos', -1, 1],
    ['amentos', -1, 1],
    ['imentos', -1, 1],
    ['ivos', -1, 8],
  ]
  var a_6 = [
    ['ada', -1, 1],
    ['ida', -1, 1],
    ['ia', -1, 1],
    ['aria', 2, 1],
    ['eria', 2, 1],
    ['iria', 2, 1],
    ['ara', -1, 1],
    ['era', -1, 1],
    ['ira', -1, 1],
    ['ava', -1, 1],
    ['asse', -1, 1],
    ['esse', -1, 1],
    ['isse', -1, 1],
    ['aste', -1, 1],
    ['este', -1, 1],
    ['iste', -1, 1],
    ['ei', -1, 1],
    ['arei', 16, 1],
    ['erei', 16, 1],
    ['irei', 16, 1],
    ['am', -1, 1],
    ['iam', 20, 1],
    ['ariam', 21, 1],
    ['eriam', 21, 1],
    ['iriam', 21, 1],
    ['aram', 20, 1],
    ['eram', 20, 1],
    ['iram', 20, 1],
    ['avam', 20, 1],
    ['em', -1, 1],
    ['arem', 29, 1],
    ['erem', 29, 1],
    ['irem', 29, 1],
    ['assem', 29, 1],
    ['essem', 29, 1],
    ['issem', 29, 1],
    ['ado', -1, 1],
    ['ido', -1, 1],
    ['ando', -1, 1],
    ['endo', -1, 1],
    ['indo', -1, 1],
    ['ara~o', -1, 1],
    ['era~o', -1, 1],
    ['ira~o', -1, 1],
    ['ar', -1, 1],
    ['er', -1, 1],
    ['ir', -1, 1],
    ['as', -1, 1],
    ['adas', 47, 1],
    ['idas', 47, 1],
    ['ias', 47, 1],
    ['arias', 50, 1],
    ['erias', 50, 1],
    ['irias', 50, 1],
    ['aras', 47, 1],
    ['eras', 47, 1],
    ['iras', 47, 1],
    ['avas', 47, 1],
    ['es', -1, 1],
    ['ardes', 58, 1],
    ['erdes', 58, 1],
    ['irdes', 58, 1],
    ['ares', 58, 1],
    ['eres', 58, 1],
    ['ires', 58, 1],
    ['asses', 58, 1],
    ['esses', 58, 1],
    ['isses', 58, 1],
    ['astes', 58, 1],
    ['estes', 58, 1],
    ['istes', 58, 1],
    ['is', -1, 1],
    ['ais', 71, 1],
    ['eis', 71, 1],
    ['areis', 73, 1],
    ['ereis', 73, 1],
    ['ireis', 73, 1],
    ['áreis', 73, 1],
    ['éreis', 73, 1],
    ['íreis', 73, 1],
    ['ásseis', 73, 1],
    ['ésseis', 73, 1],
    ['ísseis', 73, 1],
    ['áveis', 73, 1],
    ['íeis', 73, 1],
    ['aríeis', 84, 1],
    ['eríeis', 84, 1],
    ['iríeis', 84, 1],
    ['ados', -1, 1],
    ['idos', -1, 1],
    ['amos', -1, 1],
    ['áramos', 90, 1],
    ['éramos', 90, 1],
    ['íramos', 90, 1],
    ['ávamos', 90, 1],
    ['íamos', 90, 1],
    ['aríamos', 95, 1],
    ['eríamos', 95, 1],
    ['iríamos', 95, 1],
    ['emos', -1, 1],
    ['aremos', 99, 1],
    ['eremos', 99, 1],
    ['iremos', 99, 1],
    ['ássemos', 99, 1],
    ['êssemos', 99, 1],
    ['íssemos', 99, 1],
    ['imos', -1, 1],
    ['armos', -1, 1],
    ['ermos', -1, 1],
    ['irmos', -1, 1],
    ['ámos', -1, 1],
    ['arás', -1, 1],
    ['erás', -1, 1],
    ['irás', -1, 1],
    ['eu', -1, 1],
    ['iu', -1, 1],
    ['ou', -1, 1],
    ['ará', -1, 1],
    ['erá', -1, 1],
    ['irá', -1, 1],
  ]
  var a_7 = [
    ['a', -1, 1],
    ['i', -1, 1],
    ['o', -1, 1],
    ['os', -1, 1],
    ['á', -1, 1],
    ['í', -1, 1],
    ['ó', -1, 1],
  ]
  var a_8 = [
    ['e', -1, 1],
    ['ç', -1, 2],
    ['é', -1, 1],
    ['ê', -1, 1],
  ]
  var g_v = [17, 65, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 19, 12, 2]
  var I_p2 = 0
  var I_p1 = 0
  var I_pV = 0
  function r_prelude() {
    var among_var
    while (true) {
      var v_1 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_0)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('a~')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('o~')) {
              return false
            }
            break
          case 3:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_mark_regions() {
    I_pV = base.limit
    I_p1 = base.limit
    I_p2 = base.limit
    var v_1 = base.cursor
    lab0: {
      lab1: {
        var v_2 = base.cursor
        lab2: {
          if (!base.in_grouping(g_v, 97, 250)) {
            break lab2
          }
          lab3: {
            var v_3 = base.cursor
            lab4: {
              if (!base.out_grouping(g_v, 97, 250)) {
                break lab4
              }
              golab5: while (true) {
                lab6: {
                  if (!base.in_grouping(g_v, 97, 250)) {
                    break lab6
                  }
                  break golab5
                }
                if (base.cursor >= base.limit) {
                  break lab4
                }
                base.cursor++
              }
              break lab3
            }
            base.cursor = v_3
            if (!base.in_grouping(g_v, 97, 250)) {
              break lab2
            }
            golab7: while (true) {
              lab8: {
                if (!base.out_grouping(g_v, 97, 250)) {
                  break lab8
                }
                break golab7
              }
              if (base.cursor >= base.limit) {
                break lab2
              }
              base.cursor++
            }
          }
          break lab1
        }
        base.cursor = v_2
        if (!base.out_grouping(g_v, 97, 250)) {
          break lab0
        }
        lab9: {
          var v_6 = base.cursor
          lab10: {
            if (!base.out_grouping(g_v, 97, 250)) {
              break lab10
            }
            golab11: while (true) {
              lab12: {
                if (!base.in_grouping(g_v, 97, 250)) {
                  break lab12
                }
                break golab11
              }
              if (base.cursor >= base.limit) {
                break lab10
              }
              base.cursor++
            }
            break lab9
          }
          base.cursor = v_6
          if (!base.in_grouping(g_v, 97, 250)) {
            break lab0
          }
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
      }
      I_pV = base.cursor
    }
    base.cursor = v_1
    var v_8 = base.cursor
    lab13: {
      golab14: while (true) {
        lab15: {
          if (!base.in_grouping(g_v, 97, 250)) {
            break lab15
          }
          break golab14
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      golab16: while (true) {
        lab17: {
          if (!base.out_grouping(g_v, 97, 250)) {
            break lab17
          }
          break golab16
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      I_p1 = base.cursor
      golab18: while (true) {
        lab19: {
          if (!base.in_grouping(g_v, 97, 250)) {
            break lab19
          }
          break golab18
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      golab20: while (true) {
        lab21: {
          if (!base.out_grouping(g_v, 97, 250)) {
            break lab21
          }
          break golab20
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      I_p2 = base.cursor
    }
    base.cursor = v_8
    return true
  }
  function r_postlude() {
    var among_var
    while (true) {
      var v_1 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_1)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('ã')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('õ')) {
              return false
            }
            break
          case 3:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_RV() {
    if (!(I_pV <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_standard_suffix() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_5)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('log')) {
          return false
        }
        break
      case 3:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('u')) {
          return false
        }
        break
      case 4:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('ente')) {
          return false
        }
        break
      case 5:
        if (!r_R1()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_1 = base.limit - base.cursor
        lab0: {
          base.ket = base.cursor
          among_var = base.find_among_b(a_2)
          if (among_var == 0) {
            base.cursor = base.limit - v_1
            break lab0
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_1
            break lab0
          }
          if (!base.slice_del()) {
            return false
          }
          switch (among_var) {
            case 1:
              base.ket = base.cursor
              if (!base.eq_s_b('at')) {
                base.cursor = base.limit - v_1
                break lab0
              }
              base.bra = base.cursor
              if (!r_R2()) {
                base.cursor = base.limit - v_1
                break lab0
              }
              if (!base.slice_del()) {
                return false
              }
              break
          }
        }
        break
      case 6:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_2 = base.limit - base.cursor
        lab1: {
          base.ket = base.cursor
          if (base.find_among_b(a_3) == 0) {
            base.cursor = base.limit - v_2
            break lab1
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_2
            break lab1
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
      case 7:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_3 = base.limit - base.cursor
        lab2: {
          base.ket = base.cursor
          if (base.find_among_b(a_4) == 0) {
            base.cursor = base.limit - v_3
            break lab2
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_3
            break lab2
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
      case 8:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_4 = base.limit - base.cursor
        lab3: {
          base.ket = base.cursor
          if (!base.eq_s_b('at')) {
            base.cursor = base.limit - v_4
            break lab3
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_4
            break lab3
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
      case 9:
        if (!r_RV()) {
          return false
        }
        if (!base.eq_s_b('e')) {
          return false
        }
        if (!base.slice_from('ir')) {
          return false
        }
        break
    }
    return true
  }
  function r_verb_suffix() {
    if (base.cursor < I_pV) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_pV
    base.ket = base.cursor
    if (base.find_among_b(a_6) == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    base.limit_backward = v_2
    return true
  }
  function r_residual_suffix() {
    base.ket = base.cursor
    if (base.find_among_b(a_7) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_RV()) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_residual_form() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_8)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_RV()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        base.ket = base.cursor
        lab0: {
          var v_1 = base.limit - base.cursor
          lab1: {
            if (!base.eq_s_b('u')) {
              break lab1
            }
            base.bra = base.cursor
            var v_2 = base.limit - base.cursor
            if (!base.eq_s_b('g')) {
              break lab1
            }
            base.cursor = base.limit - v_2
            break lab0
          }
          base.cursor = base.limit - v_1
          if (!base.eq_s_b('i')) {
            return false
          }
          base.bra = base.cursor
          var v_3 = base.limit - base.cursor
          if (!base.eq_s_b('c')) {
            return false
          }
          base.cursor = base.limit - v_3
        }
        if (!r_RV()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('c')) {
          return false
        }
        break
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_prelude()
      base.cursor = v_1
      r_mark_regions()
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_3 = base.limit - base.cursor
      lab0: {
        lab1: {
          var v_4 = base.limit - base.cursor
          lab2: {
            var v_5 = base.limit - base.cursor
            lab3: {
              var v_6 = base.limit - base.cursor
              lab4: {
                if (!r_standard_suffix()) {
                  break lab4
                }
                break lab3
              }
              base.cursor = base.limit - v_6
              if (!r_verb_suffix()) {
                break lab2
              }
            }
            base.cursor = base.limit - v_5
            var v_7 = base.limit - base.cursor
            lab5: {
              base.ket = base.cursor
              if (!base.eq_s_b('i')) {
                break lab5
              }
              base.bra = base.cursor
              var v_8 = base.limit - base.cursor
              if (!base.eq_s_b('c')) {
                break lab5
              }
              base.cursor = base.limit - v_8
              if (!r_RV()) {
                break lab5
              }
              if (!base.slice_del()) {
                return false
              }
            }
            base.cursor = base.limit - v_7
            break lab1
          }
          base.cursor = base.limit - v_4
          if (!r_residual_suffix()) {
            break lab0
          }
        }
      }
      base.cursor = base.limit - v_3
      var v_9 = base.limit - base.cursor
      r_residual_form()
      base.cursor = base.limit - v_9
      base.cursor = base.limit_backward
      var v_10 = base.cursor
      r_postlude()
      base.cursor = v_10
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const RomanianStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['', -1, 3],
    ['I', 0, 1],
    ['U', 0, 2],
  ]
  var a_1 = [
    ['ea', -1, 3],
    ['aţia', -1, 7],
    ['aua', -1, 2],
    ['iua', -1, 4],
    ['aţie', -1, 7],
    ['ele', -1, 3],
    ['ile', -1, 5],
    ['iile', 6, 4],
    ['iei', -1, 4],
    ['atei', -1, 6],
    ['ii', -1, 4],
    ['ului', -1, 1],
    ['ul', -1, 1],
    ['elor', -1, 3],
    ['ilor', -1, 4],
    ['iilor', 14, 4],
  ]
  var a_2 = [
    ['icala', -1, 4],
    ['iciva', -1, 4],
    ['ativa', -1, 5],
    ['itiva', -1, 6],
    ['icale', -1, 4],
    ['aţiune', -1, 5],
    ['iţiune', -1, 6],
    ['atoare', -1, 5],
    ['itoare', -1, 6],
    ['ătoare', -1, 5],
    ['icitate', -1, 4],
    ['abilitate', -1, 1],
    ['ibilitate', -1, 2],
    ['ivitate', -1, 3],
    ['icive', -1, 4],
    ['ative', -1, 5],
    ['itive', -1, 6],
    ['icali', -1, 4],
    ['atori', -1, 5],
    ['icatori', 18, 4],
    ['itori', -1, 6],
    ['ători', -1, 5],
    ['icitati', -1, 4],
    ['abilitati', -1, 1],
    ['ivitati', -1, 3],
    ['icivi', -1, 4],
    ['ativi', -1, 5],
    ['itivi', -1, 6],
    ['icităi', -1, 4],
    ['abilităi', -1, 1],
    ['ivităi', -1, 3],
    ['icităţi', -1, 4],
    ['abilităţi', -1, 1],
    ['ivităţi', -1, 3],
    ['ical', -1, 4],
    ['ator', -1, 5],
    ['icator', 35, 4],
    ['itor', -1, 6],
    ['ător', -1, 5],
    ['iciv', -1, 4],
    ['ativ', -1, 5],
    ['itiv', -1, 6],
    ['icală', -1, 4],
    ['icivă', -1, 4],
    ['ativă', -1, 5],
    ['itivă', -1, 6],
  ]
  var a_3 = [
    ['ica', -1, 1],
    ['abila', -1, 1],
    ['ibila', -1, 1],
    ['oasa', -1, 1],
    ['ata', -1, 1],
    ['ita', -1, 1],
    ['anta', -1, 1],
    ['ista', -1, 3],
    ['uta', -1, 1],
    ['iva', -1, 1],
    ['ic', -1, 1],
    ['ice', -1, 1],
    ['abile', -1, 1],
    ['ibile', -1, 1],
    ['isme', -1, 3],
    ['iune', -1, 2],
    ['oase', -1, 1],
    ['ate', -1, 1],
    ['itate', 17, 1],
    ['ite', -1, 1],
    ['ante', -1, 1],
    ['iste', -1, 3],
    ['ute', -1, 1],
    ['ive', -1, 1],
    ['ici', -1, 1],
    ['abili', -1, 1],
    ['ibili', -1, 1],
    ['iuni', -1, 2],
    ['atori', -1, 1],
    ['osi', -1, 1],
    ['ati', -1, 1],
    ['itati', 30, 1],
    ['iti', -1, 1],
    ['anti', -1, 1],
    ['isti', -1, 3],
    ['uti', -1, 1],
    ['işti', -1, 3],
    ['ivi', -1, 1],
    ['ităi', -1, 1],
    ['oşi', -1, 1],
    ['ităţi', -1, 1],
    ['abil', -1, 1],
    ['ibil', -1, 1],
    ['ism', -1, 3],
    ['ator', -1, 1],
    ['os', -1, 1],
    ['at', -1, 1],
    ['it', -1, 1],
    ['ant', -1, 1],
    ['ist', -1, 3],
    ['ut', -1, 1],
    ['iv', -1, 1],
    ['ică', -1, 1],
    ['abilă', -1, 1],
    ['ibilă', -1, 1],
    ['oasă', -1, 1],
    ['ată', -1, 1],
    ['ită', -1, 1],
    ['antă', -1, 1],
    ['istă', -1, 3],
    ['ută', -1, 1],
    ['ivă', -1, 1],
  ]
  var a_4 = [
    ['ea', -1, 1],
    ['ia', -1, 1],
    ['esc', -1, 1],
    ['ăsc', -1, 1],
    ['ind', -1, 1],
    ['ând', -1, 1],
    ['are', -1, 1],
    ['ere', -1, 1],
    ['ire', -1, 1],
    ['âre', -1, 1],
    ['se', -1, 2],
    ['ase', 10, 1],
    ['sese', 10, 2],
    ['ise', 10, 1],
    ['use', 10, 1],
    ['âse', 10, 1],
    ['eşte', -1, 1],
    ['ăşte', -1, 1],
    ['eze', -1, 1],
    ['ai', -1, 1],
    ['eai', 19, 1],
    ['iai', 19, 1],
    ['sei', -1, 2],
    ['eşti', -1, 1],
    ['ăşti', -1, 1],
    ['ui', -1, 1],
    ['ezi', -1, 1],
    ['âi', -1, 1],
    ['aşi', -1, 1],
    ['seşi', -1, 2],
    ['aseşi', 29, 1],
    ['seseşi', 29, 2],
    ['iseşi', 29, 1],
    ['useşi', 29, 1],
    ['âseşi', 29, 1],
    ['işi', -1, 1],
    ['uşi', -1, 1],
    ['âşi', -1, 1],
    ['aţi', -1, 2],
    ['eaţi', 38, 1],
    ['iaţi', 38, 1],
    ['eţi', -1, 2],
    ['iţi', -1, 2],
    ['âţi', -1, 2],
    ['arăţi', -1, 1],
    ['serăţi', -1, 2],
    ['aserăţi', 45, 1],
    ['seserăţi', 45, 2],
    ['iserăţi', 45, 1],
    ['userăţi', 45, 1],
    ['âserăţi', 45, 1],
    ['irăţi', -1, 1],
    ['urăţi', -1, 1],
    ['ârăţi', -1, 1],
    ['am', -1, 1],
    ['eam', 54, 1],
    ['iam', 54, 1],
    ['em', -1, 2],
    ['asem', 57, 1],
    ['sesem', 57, 2],
    ['isem', 57, 1],
    ['usem', 57, 1],
    ['âsem', 57, 1],
    ['im', -1, 2],
    ['âm', -1, 2],
    ['ăm', -1, 2],
    ['arăm', 65, 1],
    ['serăm', 65, 2],
    ['aserăm', 67, 1],
    ['seserăm', 67, 2],
    ['iserăm', 67, 1],
    ['userăm', 67, 1],
    ['âserăm', 67, 1],
    ['irăm', 65, 1],
    ['urăm', 65, 1],
    ['ârăm', 65, 1],
    ['au', -1, 1],
    ['eau', 76, 1],
    ['iau', 76, 1],
    ['indu', -1, 1],
    ['ându', -1, 1],
    ['ez', -1, 1],
    ['ească', -1, 1],
    ['ară', -1, 1],
    ['seră', -1, 2],
    ['aseră', 84, 1],
    ['seseră', 84, 2],
    ['iseră', 84, 1],
    ['useră', 84, 1],
    ['âseră', 84, 1],
    ['iră', -1, 1],
    ['ură', -1, 1],
    ['âră', -1, 1],
    ['ează', -1, 1],
  ]
  var a_5 = [
    ['a', -1, 1],
    ['e', -1, 1],
    ['ie', 1, 1],
    ['i', -1, 1],
    ['ă', -1, 1],
  ]
  var g_v = [17, 65, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 32, 0, 0, 4]
  var B_standard_suffix_removed = false
  var I_p2 = 0
  var I_p1 = 0
  var I_pV = 0
  function r_prelude() {
    while (true) {
      var v_1 = base.cursor
      lab0: {
        golab1: while (true) {
          var v_2 = base.cursor
          lab2: {
            if (!base.in_grouping(g_v, 97, 259)) {
              break lab2
            }
            base.bra = base.cursor
            lab3: {
              var v_3 = base.cursor
              lab4: {
                if (!base.eq_s('u')) {
                  break lab4
                }
                base.ket = base.cursor
                if (!base.in_grouping(g_v, 97, 259)) {
                  break lab4
                }
                if (!base.slice_from('U')) {
                  return false
                }
                break lab3
              }
              base.cursor = v_3
              if (!base.eq_s('i')) {
                break lab2
              }
              base.ket = base.cursor
              if (!base.in_grouping(g_v, 97, 259)) {
                break lab2
              }
              if (!base.slice_from('I')) {
                return false
              }
            }
            base.cursor = v_2
            break golab1
          }
          base.cursor = v_2
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_mark_regions() {
    I_pV = base.limit
    I_p1 = base.limit
    I_p2 = base.limit
    var v_1 = base.cursor
    lab0: {
      lab1: {
        var v_2 = base.cursor
        lab2: {
          if (!base.in_grouping(g_v, 97, 259)) {
            break lab2
          }
          lab3: {
            var v_3 = base.cursor
            lab4: {
              if (!base.out_grouping(g_v, 97, 259)) {
                break lab4
              }
              golab5: while (true) {
                lab6: {
                  if (!base.in_grouping(g_v, 97, 259)) {
                    break lab6
                  }
                  break golab5
                }
                if (base.cursor >= base.limit) {
                  break lab4
                }
                base.cursor++
              }
              break lab3
            }
            base.cursor = v_3
            if (!base.in_grouping(g_v, 97, 259)) {
              break lab2
            }
            golab7: while (true) {
              lab8: {
                if (!base.out_grouping(g_v, 97, 259)) {
                  break lab8
                }
                break golab7
              }
              if (base.cursor >= base.limit) {
                break lab2
              }
              base.cursor++
            }
          }
          break lab1
        }
        base.cursor = v_2
        if (!base.out_grouping(g_v, 97, 259)) {
          break lab0
        }
        lab9: {
          var v_6 = base.cursor
          lab10: {
            if (!base.out_grouping(g_v, 97, 259)) {
              break lab10
            }
            golab11: while (true) {
              lab12: {
                if (!base.in_grouping(g_v, 97, 259)) {
                  break lab12
                }
                break golab11
              }
              if (base.cursor >= base.limit) {
                break lab10
              }
              base.cursor++
            }
            break lab9
          }
          base.cursor = v_6
          if (!base.in_grouping(g_v, 97, 259)) {
            break lab0
          }
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
      }
      I_pV = base.cursor
    }
    base.cursor = v_1
    var v_8 = base.cursor
    lab13: {
      golab14: while (true) {
        lab15: {
          if (!base.in_grouping(g_v, 97, 259)) {
            break lab15
          }
          break golab14
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      golab16: while (true) {
        lab17: {
          if (!base.out_grouping(g_v, 97, 259)) {
            break lab17
          }
          break golab16
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      I_p1 = base.cursor
      golab18: while (true) {
        lab19: {
          if (!base.in_grouping(g_v, 97, 259)) {
            break lab19
          }
          break golab18
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      golab20: while (true) {
        lab21: {
          if (!base.out_grouping(g_v, 97, 259)) {
            break lab21
          }
          break golab20
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      I_p2 = base.cursor
    }
    base.cursor = v_8
    return true
  }
  function r_postlude() {
    var among_var
    while (true) {
      var v_1 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_0)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('i')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('u')) {
              return false
            }
            break
          case 3:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_RV() {
    if (!(I_pV <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_step_0() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_1)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('a')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('e')) {
          return false
        }
        break
      case 4:
        if (!base.slice_from('i')) {
          return false
        }
        break
      case 5:
        {
          var v_1 = base.limit - base.cursor
          lab0: {
            if (!base.eq_s_b('ab')) {
              break lab0
            }
            return false
          }
          base.cursor = base.limit - v_1
        }
        if (!base.slice_from('i')) {
          return false
        }
        break
      case 6:
        if (!base.slice_from('at')) {
          return false
        }
        break
      case 7:
        if (!base.slice_from('aţi')) {
          return false
        }
        break
    }
    return true
  }
  function r_combo_suffix() {
    var among_var
    var v_1 = base.limit - base.cursor
    base.ket = base.cursor
    among_var = base.find_among_b(a_2)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R1()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_from('abil')) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('ibil')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('iv')) {
          return false
        }
        break
      case 4:
        if (!base.slice_from('ic')) {
          return false
        }
        break
      case 5:
        if (!base.slice_from('at')) {
          return false
        }
        break
      case 6:
        if (!base.slice_from('it')) {
          return false
        }
        break
    }
    B_standard_suffix_removed = true
    base.cursor = base.limit - v_1
    return true
  }
  function r_standard_suffix() {
    var among_var
    B_standard_suffix_removed = false
    while (true) {
      var v_1 = base.limit - base.cursor
      lab0: {
        if (!r_combo_suffix()) {
          break lab0
        }
        continue
      }
      base.cursor = base.limit - v_1
      break
    }
    base.ket = base.cursor
    among_var = base.find_among_b(a_3)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R2()) {
      return false
    }
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.eq_s_b('ţ')) {
          return false
        }
        base.bra = base.cursor
        if (!base.slice_from('t')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('ist')) {
          return false
        }
        break
    }
    B_standard_suffix_removed = true
    return true
  }
  function r_verb_suffix() {
    var among_var
    if (base.cursor < I_pV) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_pV
    base.ket = base.cursor
    among_var = base.find_among_b(a_4)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        lab0: {
          var v_3 = base.limit - base.cursor
          lab1: {
            if (!base.out_grouping_b(g_v, 97, 259)) {
              break lab1
            }
            break lab0
          }
          base.cursor = base.limit - v_3
          if (!base.eq_s_b('u')) {
            base.limit_backward = v_2
            return false
          }
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_del()) {
          return false
        }
        break
    }
    base.limit_backward = v_2
    return true
  }
  function r_vowel_suffix() {
    base.ket = base.cursor
    if (base.find_among_b(a_5) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_RV()) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_prelude()
      base.cursor = v_1
      r_mark_regions()
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_3 = base.limit - base.cursor
      r_step_0()
      base.cursor = base.limit - v_3
      var v_4 = base.limit - base.cursor
      r_standard_suffix()
      base.cursor = base.limit - v_4
      var v_5 = base.limit - base.cursor
      lab0: {
        lab1: {
          var v_6 = base.limit - base.cursor
          lab2: {
            if (!B_standard_suffix_removed) {
              break lab2
            }
            break lab1
          }
          base.cursor = base.limit - v_6
          if (!r_verb_suffix()) {
            break lab0
          }
        }
      }
      base.cursor = base.limit - v_5
      var v_7 = base.limit - base.cursor
      r_vowel_suffix()
      base.cursor = base.limit - v_7
      base.cursor = base.limit_backward
      var v_8 = base.cursor
      r_postlude()
      base.cursor = v_8
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const RussianStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['в', -1, 1],
    ['ив', 0, 2],
    ['ыв', 0, 2],
    ['вши', -1, 1],
    ['ивши', 3, 2],
    ['ывши', 3, 2],
    ['вшись', -1, 1],
    ['ившись', 6, 2],
    ['ывшись', 6, 2],
  ]
  var a_1 = [
    ['ее', -1, 1],
    ['ие', -1, 1],
    ['ое', -1, 1],
    ['ые', -1, 1],
    ['ими', -1, 1],
    ['ыми', -1, 1],
    ['ей', -1, 1],
    ['ий', -1, 1],
    ['ой', -1, 1],
    ['ый', -1, 1],
    ['ем', -1, 1],
    ['им', -1, 1],
    ['ом', -1, 1],
    ['ым', -1, 1],
    ['его', -1, 1],
    ['ого', -1, 1],
    ['ему', -1, 1],
    ['ому', -1, 1],
    ['их', -1, 1],
    ['ых', -1, 1],
    ['ею', -1, 1],
    ['ою', -1, 1],
    ['ую', -1, 1],
    ['юю', -1, 1],
    ['ая', -1, 1],
    ['яя', -1, 1],
  ]
  var a_2 = [
    ['ем', -1, 1],
    ['нн', -1, 1],
    ['вш', -1, 1],
    ['ивш', 2, 2],
    ['ывш', 2, 2],
    ['щ', -1, 1],
    ['ющ', 5, 1],
    ['ующ', 6, 2],
  ]
  var a_3 = [
    ['сь', -1, 1],
    ['ся', -1, 1],
  ]
  var a_4 = [
    ['ла', -1, 1],
    ['ила', 0, 2],
    ['ыла', 0, 2],
    ['на', -1, 1],
    ['ена', 3, 2],
    ['ете', -1, 1],
    ['ите', -1, 2],
    ['йте', -1, 1],
    ['ейте', 7, 2],
    ['уйте', 7, 2],
    ['ли', -1, 1],
    ['или', 10, 2],
    ['ыли', 10, 2],
    ['й', -1, 1],
    ['ей', 13, 2],
    ['уй', 13, 2],
    ['л', -1, 1],
    ['ил', 16, 2],
    ['ыл', 16, 2],
    ['ем', -1, 1],
    ['им', -1, 2],
    ['ым', -1, 2],
    ['н', -1, 1],
    ['ен', 22, 2],
    ['ло', -1, 1],
    ['ило', 24, 2],
    ['ыло', 24, 2],
    ['но', -1, 1],
    ['ено', 27, 2],
    ['нно', 27, 1],
    ['ет', -1, 1],
    ['ует', 30, 2],
    ['ит', -1, 2],
    ['ыт', -1, 2],
    ['ют', -1, 1],
    ['уют', 34, 2],
    ['ят', -1, 2],
    ['ны', -1, 1],
    ['ены', 37, 2],
    ['ть', -1, 1],
    ['ить', 39, 2],
    ['ыть', 39, 2],
    ['ешь', -1, 1],
    ['ишь', -1, 2],
    ['ю', -1, 2],
    ['ую', 44, 2],
  ]
  var a_5 = [
    ['а', -1, 1],
    ['ев', -1, 1],
    ['ов', -1, 1],
    ['е', -1, 1],
    ['ие', 3, 1],
    ['ье', 3, 1],
    ['и', -1, 1],
    ['еи', 6, 1],
    ['ии', 6, 1],
    ['ами', 6, 1],
    ['ями', 6, 1],
    ['иями', 10, 1],
    ['й', -1, 1],
    ['ей', 12, 1],
    ['ией', 13, 1],
    ['ий', 12, 1],
    ['ой', 12, 1],
    ['ам', -1, 1],
    ['ем', -1, 1],
    ['ием', 18, 1],
    ['ом', -1, 1],
    ['ям', -1, 1],
    ['иям', 21, 1],
    ['о', -1, 1],
    ['у', -1, 1],
    ['ах', -1, 1],
    ['ях', -1, 1],
    ['иях', 26, 1],
    ['ы', -1, 1],
    ['ь', -1, 1],
    ['ю', -1, 1],
    ['ию', 30, 1],
    ['ью', 30, 1],
    ['я', -1, 1],
    ['ия', 33, 1],
    ['ья', 33, 1],
  ]
  var a_6 = [
    ['ост', -1, 1],
    ['ость', -1, 1],
  ]
  var a_7 = [
    ['ейше', -1, 1],
    ['н', -1, 2],
    ['ейш', -1, 1],
    ['ь', -1, 3],
  ]
  var g_v = [33, 65, 8, 232]
  var I_p2 = 0
  var I_pV = 0
  function r_mark_regions() {
    I_pV = base.limit
    I_p2 = base.limit
    var v_1 = base.cursor
    lab0: {
      golab1: while (true) {
        lab2: {
          if (!base.in_grouping(g_v, 1072, 1103)) {
            break lab2
          }
          break golab1
        }
        if (base.cursor >= base.limit) {
          break lab0
        }
        base.cursor++
      }
      I_pV = base.cursor
      golab3: while (true) {
        lab4: {
          if (!base.out_grouping(g_v, 1072, 1103)) {
            break lab4
          }
          break golab3
        }
        if (base.cursor >= base.limit) {
          break lab0
        }
        base.cursor++
      }
      golab5: while (true) {
        lab6: {
          if (!base.in_grouping(g_v, 1072, 1103)) {
            break lab6
          }
          break golab5
        }
        if (base.cursor >= base.limit) {
          break lab0
        }
        base.cursor++
      }
      golab7: while (true) {
        lab8: {
          if (!base.out_grouping(g_v, 1072, 1103)) {
            break lab8
          }
          break golab7
        }
        if (base.cursor >= base.limit) {
          break lab0
        }
        base.cursor++
      }
      I_p2 = base.cursor
    }
    base.cursor = v_1
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_perfective_gerund() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_0)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        lab0: {
          var v_1 = base.limit - base.cursor
          lab1: {
            if (!base.eq_s_b('а')) {
              break lab1
            }
            break lab0
          }
          base.cursor = base.limit - v_1
          if (!base.eq_s_b('я')) {
            return false
          }
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_adjective() {
    base.ket = base.cursor
    if (base.find_among_b(a_1) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_adjectival() {
    var among_var
    if (!r_adjective()) {
      return false
    }
    var v_1 = base.limit - base.cursor
    lab0: {
      base.ket = base.cursor
      among_var = base.find_among_b(a_2)
      if (among_var == 0) {
        base.cursor = base.limit - v_1
        break lab0
      }
      base.bra = base.cursor
      switch (among_var) {
        case 1:
          lab1: {
            var v_2 = base.limit - base.cursor
            lab2: {
              if (!base.eq_s_b('а')) {
                break lab2
              }
              break lab1
            }
            base.cursor = base.limit - v_2
            if (!base.eq_s_b('я')) {
              base.cursor = base.limit - v_1
              break lab0
            }
          }
          if (!base.slice_del()) {
            return false
          }
          break
        case 2:
          if (!base.slice_del()) {
            return false
          }
          break
      }
    }
    return true
  }
  function r_reflexive() {
    base.ket = base.cursor
    if (base.find_among_b(a_3) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_verb() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_4)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        lab0: {
          var v_1 = base.limit - base.cursor
          lab1: {
            if (!base.eq_s_b('а')) {
              break lab1
            }
            break lab0
          }
          base.cursor = base.limit - v_1
          if (!base.eq_s_b('я')) {
            return false
          }
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_noun() {
    base.ket = base.cursor
    if (base.find_among_b(a_5) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_derivational() {
    base.ket = base.cursor
    if (base.find_among_b(a_6) == 0) {
      return false
    }
    base.bra = base.cursor
    if (!r_R2()) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_tidy_up() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_7)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        base.ket = base.cursor
        if (!base.eq_s_b('н')) {
          return false
        }
        base.bra = base.cursor
        if (!base.eq_s_b('н')) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.eq_s_b('н')) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 3:
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      lab0: {
        while (true) {
          var v_2 = base.cursor
          lab1: {
            golab2: while (true) {
              var v_3 = base.cursor
              lab3: {
                base.bra = base.cursor
                if (!base.eq_s('ё')) {
                  break lab3
                }
                base.ket = base.cursor
                base.cursor = v_3
                break golab2
              }
              base.cursor = v_3
              if (base.cursor >= base.limit) {
                break lab1
              }
              base.cursor++
            }
            if (!base.slice_from('е')) {
              return false
            }
            continue
          }
          base.cursor = v_2
          break
        }
      }
      base.cursor = v_1
      r_mark_regions()
      base.limit_backward = base.cursor
      base.cursor = base.limit
      if (base.cursor < I_pV) {
        return false
      }
      var v_6 = base.limit_backward
      base.limit_backward = I_pV
      var v_7 = base.limit - base.cursor
      lab4: {
        lab5: {
          var v_8 = base.limit - base.cursor
          lab6: {
            if (!r_perfective_gerund()) {
              break lab6
            }
            break lab5
          }
          base.cursor = base.limit - v_8
          var v_9 = base.limit - base.cursor
          lab7: {
            if (!r_reflexive()) {
              base.cursor = base.limit - v_9
              break lab7
            }
          }
          lab8: {
            var v_10 = base.limit - base.cursor
            lab9: {
              if (!r_adjectival()) {
                break lab9
              }
              break lab8
            }
            base.cursor = base.limit - v_10
            lab10: {
              if (!r_verb()) {
                break lab10
              }
              break lab8
            }
            base.cursor = base.limit - v_10
            if (!r_noun()) {
              break lab4
            }
          }
        }
      }
      base.cursor = base.limit - v_7
      var v_11 = base.limit - base.cursor
      lab11: {
        base.ket = base.cursor
        if (!base.eq_s_b('и')) {
          base.cursor = base.limit - v_11
          break lab11
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
      }
      var v_12 = base.limit - base.cursor
      r_derivational()
      base.cursor = base.limit - v_12
      var v_13 = base.limit - base.cursor
      r_tidy_up()
      base.cursor = base.limit - v_13
      base.limit_backward = v_6
      base.cursor = base.limit_backward
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const SpanishStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['', -1, 6],
    ['á', 0, 1],
    ['é', 0, 2],
    ['í', 0, 3],
    ['ó', 0, 4],
    ['ú', 0, 5],
  ]
  var a_1 = [
    ['la', -1, -1],
    ['sela', 0, -1],
    ['le', -1, -1],
    ['me', -1, -1],
    ['se', -1, -1],
    ['lo', -1, -1],
    ['selo', 5, -1],
    ['las', -1, -1],
    ['selas', 7, -1],
    ['les', -1, -1],
    ['los', -1, -1],
    ['selos', 10, -1],
    ['nos', -1, -1],
  ]
  var a_2 = [
    ['ando', -1, 6],
    ['iendo', -1, 6],
    ['yendo', -1, 7],
    ['ándo', -1, 2],
    ['iéndo', -1, 1],
    ['ar', -1, 6],
    ['er', -1, 6],
    ['ir', -1, 6],
    ['ár', -1, 3],
    ['ér', -1, 4],
    ['ír', -1, 5],
  ]
  var a_3 = [
    ['ic', -1, -1],
    ['ad', -1, -1],
    ['os', -1, -1],
    ['iv', -1, 1],
  ]
  var a_4 = [
    ['able', -1, 1],
    ['ible', -1, 1],
    ['ante', -1, 1],
  ]
  var a_5 = [
    ['ic', -1, 1],
    ['abil', -1, 1],
    ['iv', -1, 1],
  ]
  var a_6 = [
    ['ica', -1, 1],
    ['ancia', -1, 2],
    ['encia', -1, 5],
    ['adora', -1, 2],
    ['osa', -1, 1],
    ['ista', -1, 1],
    ['iva', -1, 9],
    ['anza', -1, 1],
    ['logía', -1, 3],
    ['idad', -1, 8],
    ['able', -1, 1],
    ['ible', -1, 1],
    ['ante', -1, 2],
    ['mente', -1, 7],
    ['amente', 13, 6],
    ['ación', -1, 2],
    ['ución', -1, 4],
    ['ico', -1, 1],
    ['ismo', -1, 1],
    ['oso', -1, 1],
    ['amiento', -1, 1],
    ['imiento', -1, 1],
    ['ivo', -1, 9],
    ['ador', -1, 2],
    ['icas', -1, 1],
    ['ancias', -1, 2],
    ['encias', -1, 5],
    ['adoras', -1, 2],
    ['osas', -1, 1],
    ['istas', -1, 1],
    ['ivas', -1, 9],
    ['anzas', -1, 1],
    ['logías', -1, 3],
    ['idades', -1, 8],
    ['ables', -1, 1],
    ['ibles', -1, 1],
    ['aciones', -1, 2],
    ['uciones', -1, 4],
    ['adores', -1, 2],
    ['antes', -1, 2],
    ['icos', -1, 1],
    ['ismos', -1, 1],
    ['osos', -1, 1],
    ['amientos', -1, 1],
    ['imientos', -1, 1],
    ['ivos', -1, 9],
  ]
  var a_7 = [
    ['ya', -1, 1],
    ['ye', -1, 1],
    ['yan', -1, 1],
    ['yen', -1, 1],
    ['yeron', -1, 1],
    ['yendo', -1, 1],
    ['yo', -1, 1],
    ['yas', -1, 1],
    ['yes', -1, 1],
    ['yais', -1, 1],
    ['yamos', -1, 1],
    ['yó', -1, 1],
  ]
  var a_8 = [
    ['aba', -1, 2],
    ['ada', -1, 2],
    ['ida', -1, 2],
    ['ara', -1, 2],
    ['iera', -1, 2],
    ['ía', -1, 2],
    ['aría', 5, 2],
    ['ería', 5, 2],
    ['iría', 5, 2],
    ['ad', -1, 2],
    ['ed', -1, 2],
    ['id', -1, 2],
    ['ase', -1, 2],
    ['iese', -1, 2],
    ['aste', -1, 2],
    ['iste', -1, 2],
    ['an', -1, 2],
    ['aban', 16, 2],
    ['aran', 16, 2],
    ['ieran', 16, 2],
    ['ían', 16, 2],
    ['arían', 20, 2],
    ['erían', 20, 2],
    ['irían', 20, 2],
    ['en', -1, 1],
    ['asen', 24, 2],
    ['iesen', 24, 2],
    ['aron', -1, 2],
    ['ieron', -1, 2],
    ['arán', -1, 2],
    ['erán', -1, 2],
    ['irán', -1, 2],
    ['ado', -1, 2],
    ['ido', -1, 2],
    ['ando', -1, 2],
    ['iendo', -1, 2],
    ['ar', -1, 2],
    ['er', -1, 2],
    ['ir', -1, 2],
    ['as', -1, 2],
    ['abas', 39, 2],
    ['adas', 39, 2],
    ['idas', 39, 2],
    ['aras', 39, 2],
    ['ieras', 39, 2],
    ['ías', 39, 2],
    ['arías', 45, 2],
    ['erías', 45, 2],
    ['irías', 45, 2],
    ['es', -1, 1],
    ['ases', 49, 2],
    ['ieses', 49, 2],
    ['abais', -1, 2],
    ['arais', -1, 2],
    ['ierais', -1, 2],
    ['íais', -1, 2],
    ['aríais', 55, 2],
    ['eríais', 55, 2],
    ['iríais', 55, 2],
    ['aseis', -1, 2],
    ['ieseis', -1, 2],
    ['asteis', -1, 2],
    ['isteis', -1, 2],
    ['áis', -1, 2],
    ['éis', -1, 1],
    ['aréis', 64, 2],
    ['eréis', 64, 2],
    ['iréis', 64, 2],
    ['ados', -1, 2],
    ['idos', -1, 2],
    ['amos', -1, 2],
    ['ábamos', 70, 2],
    ['áramos', 70, 2],
    ['iéramos', 70, 2],
    ['íamos', 70, 2],
    ['aríamos', 74, 2],
    ['eríamos', 74, 2],
    ['iríamos', 74, 2],
    ['emos', -1, 1],
    ['aremos', 78, 2],
    ['eremos', 78, 2],
    ['iremos', 78, 2],
    ['ásemos', 78, 2],
    ['iésemos', 78, 2],
    ['imos', -1, 2],
    ['arás', -1, 2],
    ['erás', -1, 2],
    ['irás', -1, 2],
    ['ís', -1, 2],
    ['ará', -1, 2],
    ['erá', -1, 2],
    ['irá', -1, 2],
    ['aré', -1, 2],
    ['eré', -1, 2],
    ['iré', -1, 2],
    ['ió', -1, 2],
  ]
  var a_9 = [
    ['a', -1, 1],
    ['e', -1, 2],
    ['o', -1, 1],
    ['os', -1, 1],
    ['á', -1, 1],
    ['é', -1, 2],
    ['í', -1, 1],
    ['ó', -1, 1],
  ]
  var g_v = [17, 65, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 17, 4, 10]
  var I_p2 = 0
  var I_p1 = 0
  var I_pV = 0
  function r_mark_regions() {
    I_pV = base.limit
    I_p1 = base.limit
    I_p2 = base.limit
    var v_1 = base.cursor
    lab0: {
      lab1: {
        var v_2 = base.cursor
        lab2: {
          if (!base.in_grouping(g_v, 97, 252)) {
            break lab2
          }
          lab3: {
            var v_3 = base.cursor
            lab4: {
              if (!base.out_grouping(g_v, 97, 252)) {
                break lab4
              }
              golab5: while (true) {
                lab6: {
                  if (!base.in_grouping(g_v, 97, 252)) {
                    break lab6
                  }
                  break golab5
                }
                if (base.cursor >= base.limit) {
                  break lab4
                }
                base.cursor++
              }
              break lab3
            }
            base.cursor = v_3
            if (!base.in_grouping(g_v, 97, 252)) {
              break lab2
            }
            golab7: while (true) {
              lab8: {
                if (!base.out_grouping(g_v, 97, 252)) {
                  break lab8
                }
                break golab7
              }
              if (base.cursor >= base.limit) {
                break lab2
              }
              base.cursor++
            }
          }
          break lab1
        }
        base.cursor = v_2
        if (!base.out_grouping(g_v, 97, 252)) {
          break lab0
        }
        lab9: {
          var v_6 = base.cursor
          lab10: {
            if (!base.out_grouping(g_v, 97, 252)) {
              break lab10
            }
            golab11: while (true) {
              lab12: {
                if (!base.in_grouping(g_v, 97, 252)) {
                  break lab12
                }
                break golab11
              }
              if (base.cursor >= base.limit) {
                break lab10
              }
              base.cursor++
            }
            break lab9
          }
          base.cursor = v_6
          if (!base.in_grouping(g_v, 97, 252)) {
            break lab0
          }
          if (base.cursor >= base.limit) {
            break lab0
          }
          base.cursor++
        }
      }
      I_pV = base.cursor
    }
    base.cursor = v_1
    var v_8 = base.cursor
    lab13: {
      golab14: while (true) {
        lab15: {
          if (!base.in_grouping(g_v, 97, 252)) {
            break lab15
          }
          break golab14
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      golab16: while (true) {
        lab17: {
          if (!base.out_grouping(g_v, 97, 252)) {
            break lab17
          }
          break golab16
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      I_p1 = base.cursor
      golab18: while (true) {
        lab19: {
          if (!base.in_grouping(g_v, 97, 252)) {
            break lab19
          }
          break golab18
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      golab20: while (true) {
        lab21: {
          if (!base.out_grouping(g_v, 97, 252)) {
            break lab21
          }
          break golab20
        }
        if (base.cursor >= base.limit) {
          break lab13
        }
        base.cursor++
      }
      I_p2 = base.cursor
    }
    base.cursor = v_8
    return true
  }
  function r_postlude() {
    var among_var
    while (true) {
      var v_1 = base.cursor
      lab0: {
        base.bra = base.cursor
        among_var = base.find_among(a_0)
        if (among_var == 0) {
          break lab0
        }
        base.ket = base.cursor
        switch (among_var) {
          case 1:
            if (!base.slice_from('a')) {
              return false
            }
            break
          case 2:
            if (!base.slice_from('e')) {
              return false
            }
            break
          case 3:
            if (!base.slice_from('i')) {
              return false
            }
            break
          case 4:
            if (!base.slice_from('o')) {
              return false
            }
            break
          case 5:
            if (!base.slice_from('u')) {
              return false
            }
            break
          case 6:
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
            break
        }
        continue
      }
      base.cursor = v_1
      break
    }
    return true
  }
  function r_RV() {
    if (!(I_pV <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R1() {
    if (!(I_p1 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_R2() {
    if (!(I_p2 <= base.cursor)) {
      return false
    }
    return true
  }
  function r_attached_pronoun() {
    var among_var
    base.ket = base.cursor
    if (base.find_among_b(a_1) == 0) {
      return false
    }
    base.bra = base.cursor
    among_var = base.find_among_b(a_2)
    if (among_var == 0) {
      return false
    }
    if (!r_RV()) {
      return false
    }
    switch (among_var) {
      case 1:
        base.bra = base.cursor
        if (!base.slice_from('iendo')) {
          return false
        }
        break
      case 2:
        base.bra = base.cursor
        if (!base.slice_from('ando')) {
          return false
        }
        break
      case 3:
        base.bra = base.cursor
        if (!base.slice_from('ar')) {
          return false
        }
        break
      case 4:
        base.bra = base.cursor
        if (!base.slice_from('er')) {
          return false
        }
        break
      case 5:
        base.bra = base.cursor
        if (!base.slice_from('ir')) {
          return false
        }
        break
      case 6:
        if (!base.slice_del()) {
          return false
        }
        break
      case 7:
        if (!base.eq_s_b('u')) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_standard_suffix() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_6)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_1 = base.limit - base.cursor
        lab0: {
          base.ket = base.cursor
          if (!base.eq_s_b('ic')) {
            base.cursor = base.limit - v_1
            break lab0
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_1
            break lab0
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
      case 3:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('log')) {
          return false
        }
        break
      case 4:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('u')) {
          return false
        }
        break
      case 5:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_from('ente')) {
          return false
        }
        break
      case 6:
        if (!r_R1()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_2 = base.limit - base.cursor
        lab1: {
          base.ket = base.cursor
          among_var = base.find_among_b(a_3)
          if (among_var == 0) {
            base.cursor = base.limit - v_2
            break lab1
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_2
            break lab1
          }
          if (!base.slice_del()) {
            return false
          }
          switch (among_var) {
            case 1:
              base.ket = base.cursor
              if (!base.eq_s_b('at')) {
                base.cursor = base.limit - v_2
                break lab1
              }
              base.bra = base.cursor
              if (!r_R2()) {
                base.cursor = base.limit - v_2
                break lab1
              }
              if (!base.slice_del()) {
                return false
              }
              break
          }
        }
        break
      case 7:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_3 = base.limit - base.cursor
        lab2: {
          base.ket = base.cursor
          if (base.find_among_b(a_4) == 0) {
            base.cursor = base.limit - v_3
            break lab2
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_3
            break lab2
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
      case 8:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_4 = base.limit - base.cursor
        lab3: {
          base.ket = base.cursor
          if (base.find_among_b(a_5) == 0) {
            base.cursor = base.limit - v_4
            break lab3
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_4
            break lab3
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
      case 9:
        if (!r_R2()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_5 = base.limit - base.cursor
        lab4: {
          base.ket = base.cursor
          if (!base.eq_s_b('at')) {
            base.cursor = base.limit - v_5
            break lab4
          }
          base.bra = base.cursor
          if (!r_R2()) {
            base.cursor = base.limit - v_5
            break lab4
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
    }
    return true
  }
  function r_y_verb_suffix() {
    if (base.cursor < I_pV) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_pV
    base.ket = base.cursor
    if (base.find_among_b(a_7) == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    if (!base.eq_s_b('u')) {
      return false
    }
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_verb_suffix() {
    var among_var
    if (base.cursor < I_pV) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_pV
    base.ket = base.cursor
    among_var = base.find_among_b(a_8)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    switch (among_var) {
      case 1:
        var v_3 = base.limit - base.cursor
        lab0: {
          if (!base.eq_s_b('u')) {
            base.cursor = base.limit - v_3
            break lab0
          }
          var v_4 = base.limit - base.cursor
          if (!base.eq_s_b('g')) {
            base.cursor = base.limit - v_3
            break lab0
          }
          base.cursor = base.limit - v_4
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_residual_suffix() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_9)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!r_RV()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!r_RV()) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        var v_1 = base.limit - base.cursor
        lab0: {
          base.ket = base.cursor
          if (!base.eq_s_b('u')) {
            base.cursor = base.limit - v_1
            break lab0
          }
          base.bra = base.cursor
          var v_2 = base.limit - base.cursor
          if (!base.eq_s_b('g')) {
            base.cursor = base.limit - v_1
            break lab0
          }
          base.cursor = base.limit - v_2
          if (!r_RV()) {
            base.cursor = base.limit - v_1
            break lab0
          }
          if (!base.slice_del()) {
            return false
          }
        }
        break
    }
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      r_mark_regions()
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_2 = base.limit - base.cursor
      r_attached_pronoun()
      base.cursor = base.limit - v_2
      var v_3 = base.limit - base.cursor
      lab0: {
        lab1: {
          var v_4 = base.limit - base.cursor
          lab2: {
            if (!r_standard_suffix()) {
              break lab2
            }
            break lab1
          }
          base.cursor = base.limit - v_4
          lab3: {
            if (!r_y_verb_suffix()) {
              break lab3
            }
            break lab1
          }
          base.cursor = base.limit - v_4
          if (!r_verb_suffix()) {
            break lab0
          }
        }
      }
      base.cursor = base.limit - v_3
      var v_5 = base.limit - base.cursor
      r_residual_suffix()
      base.cursor = base.limit - v_5
      base.cursor = base.limit_backward
      var v_6 = base.cursor
      r_postlude()
      base.cursor = v_6
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const SwedishStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['a', -1, 1],
    ['arna', 0, 1],
    ['erna', 0, 1],
    ['heterna', 2, 1],
    ['orna', 0, 1],
    ['ad', -1, 1],
    ['e', -1, 1],
    ['ade', 6, 1],
    ['ande', 6, 1],
    ['arne', 6, 1],
    ['are', 6, 1],
    ['aste', 6, 1],
    ['en', -1, 1],
    ['anden', 12, 1],
    ['aren', 12, 1],
    ['heten', 12, 1],
    ['ern', -1, 1],
    ['ar', -1, 1],
    ['er', -1, 1],
    ['heter', 18, 1],
    ['or', -1, 1],
    ['s', -1, 2],
    ['as', 21, 1],
    ['arnas', 22, 1],
    ['ernas', 22, 1],
    ['ornas', 22, 1],
    ['es', 21, 1],
    ['ades', 26, 1],
    ['andes', 26, 1],
    ['ens', 21, 1],
    ['arens', 29, 1],
    ['hetens', 29, 1],
    ['erns', 21, 1],
    ['at', -1, 1],
    ['andet', -1, 1],
    ['het', -1, 1],
    ['ast', -1, 1],
  ]
  var a_1 = [
    ['dd', -1, -1],
    ['gd', -1, -1],
    ['nn', -1, -1],
    ['dt', -1, -1],
    ['gt', -1, -1],
    ['kt', -1, -1],
    ['tt', -1, -1],
  ]
  var a_2 = [
    ['ig', -1, 1],
    ['lig', 0, 1],
    ['els', -1, 1],
    ['fullt', -1, 3],
    ['löst', -1, 2],
  ]
  var g_v = [17, 65, 16, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 24, 0, 32]
  var g_s_ending = [119, 127, 149]
  var I_x = 0
  var I_p1 = 0
  function r_mark_regions() {
    I_p1 = base.limit
    var v_1 = base.cursor
    {
      var c1 = base.cursor + 3
      if (c1 > base.limit) {
        return false
      }
      base.cursor = c1
    }
    I_x = base.cursor
    base.cursor = v_1
    golab0: while (true) {
      var v_2 = base.cursor
      lab1: {
        if (!base.in_grouping(g_v, 97, 246)) {
          break lab1
        }
        base.cursor = v_2
        break golab0
      }
      base.cursor = v_2
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    golab2: while (true) {
      lab3: {
        if (!base.out_grouping(g_v, 97, 246)) {
          break lab3
        }
        break golab2
      }
      if (base.cursor >= base.limit) {
        return false
      }
      base.cursor++
    }
    I_p1 = base.cursor
    lab4: {
      if (!(I_p1 < I_x)) {
        break lab4
      }
      I_p1 = I_x
    }
    return true
  }
  function r_main_suffix() {
    var among_var
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    among_var = base.find_among_b(a_0)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    base.limit_backward = v_2
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.in_grouping_b(g_s_ending, 98, 121)) {
          return false
        }
        if (!base.slice_del()) {
          return false
        }
        break
    }
    return true
  }
  function r_consonant_pair() {
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    var v_3 = base.limit - base.cursor
    if (base.find_among_b(a_1) == 0) {
      base.limit_backward = v_2
      return false
    }
    base.cursor = base.limit - v_3
    base.ket = base.cursor
    if (base.cursor <= base.limit_backward) {
      base.limit_backward = v_2
      return false
    }
    base.cursor--
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    base.limit_backward = v_2
    return true
  }
  function r_other_suffix() {
    var among_var
    if (base.cursor < I_p1) {
      return false
    }
    var v_2 = base.limit_backward
    base.limit_backward = I_p1
    base.ket = base.cursor
    among_var = base.find_among_b(a_2)
    if (among_var == 0) {
      base.limit_backward = v_2
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!base.slice_del()) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('lös')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('full')) {
          return false
        }
        break
    }
    base.limit_backward = v_2
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      var v_1 = base.cursor
      r_mark_regions()
      base.cursor = v_1
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_2 = base.limit - base.cursor
      r_main_suffix()
      base.cursor = base.limit - v_2
      var v_3 = base.limit - base.cursor
      r_consonant_pair()
      base.cursor = base.limit - v_3
      var v_4 = base.limit - base.cursor
      r_other_suffix()
      base.cursor = base.limit - v_4
      base.cursor = base.limit_backward
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}
const TurkishStemmer = function () {
  var base = new BaseStemmer()
  var a_0 = [
    ['m', -1, -1],
    ['n', -1, -1],
    ['miz', -1, -1],
    ['niz', -1, -1],
    ['muz', -1, -1],
    ['nuz', -1, -1],
    ['müz', -1, -1],
    ['nüz', -1, -1],
    ['mız', -1, -1],
    ['nız', -1, -1],
  ]
  var a_1 = [
    ['leri', -1, -1],
    ['ları', -1, -1],
  ]
  var a_2 = [
    ['ni', -1, -1],
    ['nu', -1, -1],
    ['nü', -1, -1],
    ['nı', -1, -1],
  ]
  var a_3 = [
    ['in', -1, -1],
    ['un', -1, -1],
    ['ün', -1, -1],
    ['ın', -1, -1],
  ]
  var a_4 = [
    ['a', -1, -1],
    ['e', -1, -1],
  ]
  var a_5 = [
    ['na', -1, -1],
    ['ne', -1, -1],
  ]
  var a_6 = [
    ['da', -1, -1],
    ['ta', -1, -1],
    ['de', -1, -1],
    ['te', -1, -1],
  ]
  var a_7 = [
    ['nda', -1, -1],
    ['nde', -1, -1],
  ]
  var a_8 = [
    ['dan', -1, -1],
    ['tan', -1, -1],
    ['den', -1, -1],
    ['ten', -1, -1],
  ]
  var a_9 = [
    ['ndan', -1, -1],
    ['nden', -1, -1],
  ]
  var a_10 = [
    ['la', -1, -1],
    ['le', -1, -1],
  ]
  var a_11 = [
    ['ca', -1, -1],
    ['ce', -1, -1],
  ]
  var a_12 = [
    ['im', -1, -1],
    ['um', -1, -1],
    ['üm', -1, -1],
    ['ım', -1, -1],
  ]
  var a_13 = [
    ['sin', -1, -1],
    ['sun', -1, -1],
    ['sün', -1, -1],
    ['sın', -1, -1],
  ]
  var a_14 = [
    ['iz', -1, -1],
    ['uz', -1, -1],
    ['üz', -1, -1],
    ['ız', -1, -1],
  ]
  var a_15 = [
    ['siniz', -1, -1],
    ['sunuz', -1, -1],
    ['sünüz', -1, -1],
    ['sınız', -1, -1],
  ]
  var a_16 = [
    ['lar', -1, -1],
    ['ler', -1, -1],
  ]
  var a_17 = [
    ['niz', -1, -1],
    ['nuz', -1, -1],
    ['nüz', -1, -1],
    ['nız', -1, -1],
  ]
  var a_18 = [
    ['dir', -1, -1],
    ['tir', -1, -1],
    ['dur', -1, -1],
    ['tur', -1, -1],
    ['dür', -1, -1],
    ['tür', -1, -1],
    ['dır', -1, -1],
    ['tır', -1, -1],
  ]
  var a_19 = [
    ['casına', -1, -1],
    ['cesine', -1, -1],
  ]
  var a_20 = [
    ['di', -1, -1],
    ['ti', -1, -1],
    ['dik', -1, -1],
    ['tik', -1, -1],
    ['duk', -1, -1],
    ['tuk', -1, -1],
    ['dük', -1, -1],
    ['tük', -1, -1],
    ['dık', -1, -1],
    ['tık', -1, -1],
    ['dim', -1, -1],
    ['tim', -1, -1],
    ['dum', -1, -1],
    ['tum', -1, -1],
    ['düm', -1, -1],
    ['tüm', -1, -1],
    ['dım', -1, -1],
    ['tım', -1, -1],
    ['din', -1, -1],
    ['tin', -1, -1],
    ['dun', -1, -1],
    ['tun', -1, -1],
    ['dün', -1, -1],
    ['tün', -1, -1],
    ['dın', -1, -1],
    ['tın', -1, -1],
    ['du', -1, -1],
    ['tu', -1, -1],
    ['dü', -1, -1],
    ['tü', -1, -1],
    ['dı', -1, -1],
    ['tı', -1, -1],
  ]
  var a_21 = [
    ['sa', -1, -1],
    ['se', -1, -1],
    ['sak', -1, -1],
    ['sek', -1, -1],
    ['sam', -1, -1],
    ['sem', -1, -1],
    ['san', -1, -1],
    ['sen', -1, -1],
  ]
  var a_22 = [
    ['miş', -1, -1],
    ['muş', -1, -1],
    ['müş', -1, -1],
    ['mış', -1, -1],
  ]
  var a_23 = [
    ['b', -1, 1],
    ['c', -1, 2],
    ['d', -1, 3],
    ['ğ', -1, 4],
  ]
  var g_vowel = [
    17, 65, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 32, 8, 0, 0, 0, 0, 0, 0, 1,
  ]
  var g_U = [1, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 1]
  var g_vowel1 = [1, 64, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]
  var g_vowel2 = [17, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 130]
  var g_vowel3 = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]
  var g_vowel4 = [17]
  var g_vowel5 = [65]
  var g_vowel6 = [65]
  var B_continue_stemming_noun_suffixes = false
  function r_check_vowel_harmony() {
    var v_1 = base.limit - base.cursor
    golab0: while (true) {
      var v_2 = base.limit - base.cursor
      lab1: {
        if (!base.in_grouping_b(g_vowel, 97, 305)) {
          break lab1
        }
        base.cursor = base.limit - v_2
        break golab0
      }
      base.cursor = base.limit - v_2
      if (base.cursor <= base.limit_backward) {
        return false
      }
      base.cursor--
    }
    lab2: {
      var v_3 = base.limit - base.cursor
      lab3: {
        if (!base.eq_s_b('a')) {
          break lab3
        }
        golab4: while (true) {
          var v_4 = base.limit - base.cursor
          lab5: {
            if (!base.in_grouping_b(g_vowel1, 97, 305)) {
              break lab5
            }
            base.cursor = base.limit - v_4
            break golab4
          }
          base.cursor = base.limit - v_4
          if (base.cursor <= base.limit_backward) {
            break lab3
          }
          base.cursor--
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      lab6: {
        if (!base.eq_s_b('e')) {
          break lab6
        }
        golab7: while (true) {
          var v_5 = base.limit - base.cursor
          lab8: {
            if (!base.in_grouping_b(g_vowel2, 101, 252)) {
              break lab8
            }
            base.cursor = base.limit - v_5
            break golab7
          }
          base.cursor = base.limit - v_5
          if (base.cursor <= base.limit_backward) {
            break lab6
          }
          base.cursor--
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      lab9: {
        if (!base.eq_s_b('ı')) {
          break lab9
        }
        golab10: while (true) {
          var v_6 = base.limit - base.cursor
          lab11: {
            if (!base.in_grouping_b(g_vowel3, 97, 305)) {
              break lab11
            }
            base.cursor = base.limit - v_6
            break golab10
          }
          base.cursor = base.limit - v_6
          if (base.cursor <= base.limit_backward) {
            break lab9
          }
          base.cursor--
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      lab12: {
        if (!base.eq_s_b('i')) {
          break lab12
        }
        golab13: while (true) {
          var v_7 = base.limit - base.cursor
          lab14: {
            if (!base.in_grouping_b(g_vowel4, 101, 105)) {
              break lab14
            }
            base.cursor = base.limit - v_7
            break golab13
          }
          base.cursor = base.limit - v_7
          if (base.cursor <= base.limit_backward) {
            break lab12
          }
          base.cursor--
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      lab15: {
        if (!base.eq_s_b('o')) {
          break lab15
        }
        golab16: while (true) {
          var v_8 = base.limit - base.cursor
          lab17: {
            if (!base.in_grouping_b(g_vowel5, 111, 117)) {
              break lab17
            }
            base.cursor = base.limit - v_8
            break golab16
          }
          base.cursor = base.limit - v_8
          if (base.cursor <= base.limit_backward) {
            break lab15
          }
          base.cursor--
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      lab18: {
        if (!base.eq_s_b('ö')) {
          break lab18
        }
        golab19: while (true) {
          var v_9 = base.limit - base.cursor
          lab20: {
            if (!base.in_grouping_b(g_vowel6, 246, 252)) {
              break lab20
            }
            base.cursor = base.limit - v_9
            break golab19
          }
          base.cursor = base.limit - v_9
          if (base.cursor <= base.limit_backward) {
            break lab18
          }
          base.cursor--
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      lab21: {
        if (!base.eq_s_b('u')) {
          break lab21
        }
        golab22: while (true) {
          var v_10 = base.limit - base.cursor
          lab23: {
            if (!base.in_grouping_b(g_vowel5, 111, 117)) {
              break lab23
            }
            base.cursor = base.limit - v_10
            break golab22
          }
          base.cursor = base.limit - v_10
          if (base.cursor <= base.limit_backward) {
            break lab21
          }
          base.cursor--
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      if (!base.eq_s_b('ü')) {
        return false
      }
      golab24: while (true) {
        var v_11 = base.limit - base.cursor
        lab25: {
          if (!base.in_grouping_b(g_vowel6, 246, 252)) {
            break lab25
          }
          base.cursor = base.limit - v_11
          break golab24
        }
        base.cursor = base.limit - v_11
        if (base.cursor <= base.limit_backward) {
          return false
        }
        base.cursor--
      }
    }
    base.cursor = base.limit - v_1
    return true
  }
  function r_mark_suffix_with_optional_n_consonant() {
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        if (!base.eq_s_b('n')) {
          break lab1
        }
        var v_2 = base.limit - base.cursor
        if (!base.in_grouping_b(g_vowel, 97, 305)) {
          break lab1
        }
        base.cursor = base.limit - v_2
        break lab0
      }
      base.cursor = base.limit - v_1
      {
        var v_3 = base.limit - base.cursor
        lab2: {
          var v_4 = base.limit - base.cursor
          if (!base.eq_s_b('n')) {
            break lab2
          }
          base.cursor = base.limit - v_4
          return false
        }
        base.cursor = base.limit - v_3
      }
      var v_5 = base.limit - base.cursor
      if (base.cursor <= base.limit_backward) {
        return false
      }
      base.cursor--
      if (!base.in_grouping_b(g_vowel, 97, 305)) {
        return false
      }
      base.cursor = base.limit - v_5
    }
    return true
  }
  function r_mark_suffix_with_optional_s_consonant() {
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        if (!base.eq_s_b('s')) {
          break lab1
        }
        var v_2 = base.limit - base.cursor
        if (!base.in_grouping_b(g_vowel, 97, 305)) {
          break lab1
        }
        base.cursor = base.limit - v_2
        break lab0
      }
      base.cursor = base.limit - v_1
      {
        var v_3 = base.limit - base.cursor
        lab2: {
          var v_4 = base.limit - base.cursor
          if (!base.eq_s_b('s')) {
            break lab2
          }
          base.cursor = base.limit - v_4
          return false
        }
        base.cursor = base.limit - v_3
      }
      var v_5 = base.limit - base.cursor
      if (base.cursor <= base.limit_backward) {
        return false
      }
      base.cursor--
      if (!base.in_grouping_b(g_vowel, 97, 305)) {
        return false
      }
      base.cursor = base.limit - v_5
    }
    return true
  }
  function r_mark_suffix_with_optional_y_consonant() {
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        if (!base.eq_s_b('y')) {
          break lab1
        }
        var v_2 = base.limit - base.cursor
        if (!base.in_grouping_b(g_vowel, 97, 305)) {
          break lab1
        }
        base.cursor = base.limit - v_2
        break lab0
      }
      base.cursor = base.limit - v_1
      {
        var v_3 = base.limit - base.cursor
        lab2: {
          var v_4 = base.limit - base.cursor
          if (!base.eq_s_b('y')) {
            break lab2
          }
          base.cursor = base.limit - v_4
          return false
        }
        base.cursor = base.limit - v_3
      }
      var v_5 = base.limit - base.cursor
      if (base.cursor <= base.limit_backward) {
        return false
      }
      base.cursor--
      if (!base.in_grouping_b(g_vowel, 97, 305)) {
        return false
      }
      base.cursor = base.limit - v_5
    }
    return true
  }
  function r_mark_suffix_with_optional_U_vowel() {
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        if (!base.in_grouping_b(g_U, 105, 305)) {
          break lab1
        }
        var v_2 = base.limit - base.cursor
        if (!base.out_grouping_b(g_vowel, 97, 305)) {
          break lab1
        }
        base.cursor = base.limit - v_2
        break lab0
      }
      base.cursor = base.limit - v_1
      {
        var v_3 = base.limit - base.cursor
        lab2: {
          var v_4 = base.limit - base.cursor
          if (!base.in_grouping_b(g_U, 105, 305)) {
            break lab2
          }
          base.cursor = base.limit - v_4
          return false
        }
        base.cursor = base.limit - v_3
      }
      var v_5 = base.limit - base.cursor
      if (base.cursor <= base.limit_backward) {
        return false
      }
      base.cursor--
      if (!base.out_grouping_b(g_vowel, 97, 305)) {
        return false
      }
      base.cursor = base.limit - v_5
    }
    return true
  }
  function r_mark_possessives() {
    if (base.find_among_b(a_0) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_U_vowel()) {
      return false
    }
    return true
  }
  function r_mark_sU() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (!base.in_grouping_b(g_U, 105, 305)) {
      return false
    }
    if (!r_mark_suffix_with_optional_s_consonant()) {
      return false
    }
    return true
  }
  function r_mark_lArI() {
    if (base.find_among_b(a_1) == 0) {
      return false
    }
    return true
  }
  function r_mark_yU() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (!base.in_grouping_b(g_U, 105, 305)) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_mark_nU() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_2) == 0) {
      return false
    }
    return true
  }
  function r_mark_nUn() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_3) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_n_consonant()) {
      return false
    }
    return true
  }
  function r_mark_yA() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_4) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_mark_nA() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_5) == 0) {
      return false
    }
    return true
  }
  function r_mark_DA() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_6) == 0) {
      return false
    }
    return true
  }
  function r_mark_ndA() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_7) == 0) {
      return false
    }
    return true
  }
  function r_mark_DAn() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_8) == 0) {
      return false
    }
    return true
  }
  function r_mark_ndAn() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_9) == 0) {
      return false
    }
    return true
  }
  function r_mark_ylA() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_10) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_mark_ki() {
    if (!base.eq_s_b('ki')) {
      return false
    }
    return true
  }
  function r_mark_ncA() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_11) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_n_consonant()) {
      return false
    }
    return true
  }
  function r_mark_yUm() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_12) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_mark_sUn() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_13) == 0) {
      return false
    }
    return true
  }
  function r_mark_yUz() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_14) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_mark_sUnUz() {
    if (base.find_among_b(a_15) == 0) {
      return false
    }
    return true
  }
  function r_mark_lAr() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_16) == 0) {
      return false
    }
    return true
  }
  function r_mark_nUz() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_17) == 0) {
      return false
    }
    return true
  }
  function r_mark_DUr() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_18) == 0) {
      return false
    }
    return true
  }
  function r_mark_cAsInA() {
    if (base.find_among_b(a_19) == 0) {
      return false
    }
    return true
  }
  function r_mark_yDU() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_20) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_mark_ysA() {
    if (base.find_among_b(a_21) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_mark_ymUs_() {
    if (!r_check_vowel_harmony()) {
      return false
    }
    if (base.find_among_b(a_22) == 0) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_mark_yken() {
    if (!base.eq_s_b('ken')) {
      return false
    }
    if (!r_mark_suffix_with_optional_y_consonant()) {
      return false
    }
    return true
  }
  function r_stem_nominal_verb_suffixes() {
    base.ket = base.cursor
    B_continue_stemming_noun_suffixes = true
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        lab2: {
          var v_2 = base.limit - base.cursor
          lab3: {
            if (!r_mark_ymUs_()) {
              break lab3
            }
            break lab2
          }
          base.cursor = base.limit - v_2
          lab4: {
            if (!r_mark_yDU()) {
              break lab4
            }
            break lab2
          }
          base.cursor = base.limit - v_2
          lab5: {
            if (!r_mark_ysA()) {
              break lab5
            }
            break lab2
          }
          base.cursor = base.limit - v_2
          if (!r_mark_yken()) {
            break lab1
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab6: {
        if (!r_mark_cAsInA()) {
          break lab6
        }
        lab7: {
          var v_3 = base.limit - base.cursor
          lab8: {
            if (!r_mark_sUnUz()) {
              break lab8
            }
            break lab7
          }
          base.cursor = base.limit - v_3
          lab9: {
            if (!r_mark_lAr()) {
              break lab9
            }
            break lab7
          }
          base.cursor = base.limit - v_3
          lab10: {
            if (!r_mark_yUm()) {
              break lab10
            }
            break lab7
          }
          base.cursor = base.limit - v_3
          lab11: {
            if (!r_mark_sUn()) {
              break lab11
            }
            break lab7
          }
          base.cursor = base.limit - v_3
          lab12: {
            if (!r_mark_yUz()) {
              break lab12
            }
            break lab7
          }
          base.cursor = base.limit - v_3
        }
        if (!r_mark_ymUs_()) {
          break lab6
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab13: {
        if (!r_mark_lAr()) {
          break lab13
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_4 = base.limit - base.cursor
        lab14: {
          base.ket = base.cursor
          lab15: {
            var v_5 = base.limit - base.cursor
            lab16: {
              if (!r_mark_DUr()) {
                break lab16
              }
              break lab15
            }
            base.cursor = base.limit - v_5
            lab17: {
              if (!r_mark_yDU()) {
                break lab17
              }
              break lab15
            }
            base.cursor = base.limit - v_5
            lab18: {
              if (!r_mark_ysA()) {
                break lab18
              }
              break lab15
            }
            base.cursor = base.limit - v_5
            if (!r_mark_ymUs_()) {
              base.cursor = base.limit - v_4
              break lab14
            }
          }
        }
        B_continue_stemming_noun_suffixes = false
        break lab0
      }
      base.cursor = base.limit - v_1
      lab19: {
        if (!r_mark_nUz()) {
          break lab19
        }
        lab20: {
          var v_6 = base.limit - base.cursor
          lab21: {
            if (!r_mark_yDU()) {
              break lab21
            }
            break lab20
          }
          base.cursor = base.limit - v_6
          if (!r_mark_ysA()) {
            break lab19
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab22: {
        lab23: {
          var v_7 = base.limit - base.cursor
          lab24: {
            if (!r_mark_sUnUz()) {
              break lab24
            }
            break lab23
          }
          base.cursor = base.limit - v_7
          lab25: {
            if (!r_mark_yUz()) {
              break lab25
            }
            break lab23
          }
          base.cursor = base.limit - v_7
          lab26: {
            if (!r_mark_sUn()) {
              break lab26
            }
            break lab23
          }
          base.cursor = base.limit - v_7
          if (!r_mark_yUm()) {
            break lab22
          }
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_8 = base.limit - base.cursor
        lab27: {
          base.ket = base.cursor
          if (!r_mark_ymUs_()) {
            base.cursor = base.limit - v_8
            break lab27
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      if (!r_mark_DUr()) {
        return false
      }
      base.bra = base.cursor
      if (!base.slice_del()) {
        return false
      }
      var v_9 = base.limit - base.cursor
      lab28: {
        base.ket = base.cursor
        lab29: {
          var v_10 = base.limit - base.cursor
          lab30: {
            if (!r_mark_sUnUz()) {
              break lab30
            }
            break lab29
          }
          base.cursor = base.limit - v_10
          lab31: {
            if (!r_mark_lAr()) {
              break lab31
            }
            break lab29
          }
          base.cursor = base.limit - v_10
          lab32: {
            if (!r_mark_yUm()) {
              break lab32
            }
            break lab29
          }
          base.cursor = base.limit - v_10
          lab33: {
            if (!r_mark_sUn()) {
              break lab33
            }
            break lab29
          }
          base.cursor = base.limit - v_10
          lab34: {
            if (!r_mark_yUz()) {
              break lab34
            }
            break lab29
          }
          base.cursor = base.limit - v_10
        }
        if (!r_mark_ymUs_()) {
          base.cursor = base.limit - v_9
          break lab28
        }
      }
    }
    base.bra = base.cursor
    if (!base.slice_del()) {
      return false
    }
    return true
  }
  function r_stem_suffix_chain_before_ki() {
    base.ket = base.cursor
    if (!r_mark_ki()) {
      return false
    }
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        if (!r_mark_DA()) {
          break lab1
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_2 = base.limit - base.cursor
        lab2: {
          base.ket = base.cursor
          lab3: {
            var v_3 = base.limit - base.cursor
            lab4: {
              if (!r_mark_lAr()) {
                break lab4
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              var v_4 = base.limit - base.cursor
              lab5: {
                if (!r_stem_suffix_chain_before_ki()) {
                  base.cursor = base.limit - v_4
                  break lab5
                }
              }
              break lab3
            }
            base.cursor = base.limit - v_3
            if (!r_mark_possessives()) {
              base.cursor = base.limit - v_2
              break lab2
            }
            base.bra = base.cursor
            if (!base.slice_del()) {
              return false
            }
            var v_5 = base.limit - base.cursor
            lab6: {
              base.ket = base.cursor
              if (!r_mark_lAr()) {
                base.cursor = base.limit - v_5
                break lab6
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              if (!r_stem_suffix_chain_before_ki()) {
                base.cursor = base.limit - v_5
                break lab6
              }
            }
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab7: {
        if (!r_mark_nUn()) {
          break lab7
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_6 = base.limit - base.cursor
        lab8: {
          base.ket = base.cursor
          lab9: {
            var v_7 = base.limit - base.cursor
            lab10: {
              if (!r_mark_lArI()) {
                break lab10
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              break lab9
            }
            base.cursor = base.limit - v_7
            lab11: {
              base.ket = base.cursor
              lab12: {
                var v_8 = base.limit - base.cursor
                lab13: {
                  if (!r_mark_possessives()) {
                    break lab13
                  }
                  break lab12
                }
                base.cursor = base.limit - v_8
                if (!r_mark_sU()) {
                  break lab11
                }
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              var v_9 = base.limit - base.cursor
              lab14: {
                base.ket = base.cursor
                if (!r_mark_lAr()) {
                  base.cursor = base.limit - v_9
                  break lab14
                }
                base.bra = base.cursor
                if (!base.slice_del()) {
                  return false
                }
                if (!r_stem_suffix_chain_before_ki()) {
                  base.cursor = base.limit - v_9
                  break lab14
                }
              }
              break lab9
            }
            base.cursor = base.limit - v_7
            if (!r_stem_suffix_chain_before_ki()) {
              base.cursor = base.limit - v_6
              break lab8
            }
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      if (!r_mark_ndA()) {
        return false
      }
      lab15: {
        var v_10 = base.limit - base.cursor
        lab16: {
          if (!r_mark_lArI()) {
            break lab16
          }
          base.bra = base.cursor
          if (!base.slice_del()) {
            return false
          }
          break lab15
        }
        base.cursor = base.limit - v_10
        lab17: {
          if (!r_mark_sU()) {
            break lab17
          }
          base.bra = base.cursor
          if (!base.slice_del()) {
            return false
          }
          var v_11 = base.limit - base.cursor
          lab18: {
            base.ket = base.cursor
            if (!r_mark_lAr()) {
              base.cursor = base.limit - v_11
              break lab18
            }
            base.bra = base.cursor
            if (!base.slice_del()) {
              return false
            }
            if (!r_stem_suffix_chain_before_ki()) {
              base.cursor = base.limit - v_11
              break lab18
            }
          }
          break lab15
        }
        base.cursor = base.limit - v_10
        if (!r_stem_suffix_chain_before_ki()) {
          return false
        }
      }
    }
    return true
  }
  function r_stem_noun_suffixes() {
    lab0: {
      var v_1 = base.limit - base.cursor
      lab1: {
        base.ket = base.cursor
        if (!r_mark_lAr()) {
          break lab1
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_2 = base.limit - base.cursor
        lab2: {
          if (!r_stem_suffix_chain_before_ki()) {
            base.cursor = base.limit - v_2
            break lab2
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab3: {
        base.ket = base.cursor
        if (!r_mark_ncA()) {
          break lab3
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_3 = base.limit - base.cursor
        lab4: {
          lab5: {
            var v_4 = base.limit - base.cursor
            lab6: {
              base.ket = base.cursor
              if (!r_mark_lArI()) {
                break lab6
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              break lab5
            }
            base.cursor = base.limit - v_4
            lab7: {
              base.ket = base.cursor
              lab8: {
                var v_5 = base.limit - base.cursor
                lab9: {
                  if (!r_mark_possessives()) {
                    break lab9
                  }
                  break lab8
                }
                base.cursor = base.limit - v_5
                if (!r_mark_sU()) {
                  break lab7
                }
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              var v_6 = base.limit - base.cursor
              lab10: {
                base.ket = base.cursor
                if (!r_mark_lAr()) {
                  base.cursor = base.limit - v_6
                  break lab10
                }
                base.bra = base.cursor
                if (!base.slice_del()) {
                  return false
                }
                if (!r_stem_suffix_chain_before_ki()) {
                  base.cursor = base.limit - v_6
                  break lab10
                }
              }
              break lab5
            }
            base.cursor = base.limit - v_4
            base.ket = base.cursor
            if (!r_mark_lAr()) {
              base.cursor = base.limit - v_3
              break lab4
            }
            base.bra = base.cursor
            if (!base.slice_del()) {
              return false
            }
            if (!r_stem_suffix_chain_before_ki()) {
              base.cursor = base.limit - v_3
              break lab4
            }
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab11: {
        base.ket = base.cursor
        lab12: {
          var v_7 = base.limit - base.cursor
          lab13: {
            if (!r_mark_ndA()) {
              break lab13
            }
            break lab12
          }
          base.cursor = base.limit - v_7
          if (!r_mark_nA()) {
            break lab11
          }
        }
        lab14: {
          var v_8 = base.limit - base.cursor
          lab15: {
            if (!r_mark_lArI()) {
              break lab15
            }
            base.bra = base.cursor
            if (!base.slice_del()) {
              return false
            }
            break lab14
          }
          base.cursor = base.limit - v_8
          lab16: {
            if (!r_mark_sU()) {
              break lab16
            }
            base.bra = base.cursor
            if (!base.slice_del()) {
              return false
            }
            var v_9 = base.limit - base.cursor
            lab17: {
              base.ket = base.cursor
              if (!r_mark_lAr()) {
                base.cursor = base.limit - v_9
                break lab17
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              if (!r_stem_suffix_chain_before_ki()) {
                base.cursor = base.limit - v_9
                break lab17
              }
            }
            break lab14
          }
          base.cursor = base.limit - v_8
          if (!r_stem_suffix_chain_before_ki()) {
            break lab11
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab18: {
        base.ket = base.cursor
        lab19: {
          var v_10 = base.limit - base.cursor
          lab20: {
            if (!r_mark_ndAn()) {
              break lab20
            }
            break lab19
          }
          base.cursor = base.limit - v_10
          if (!r_mark_nU()) {
            break lab18
          }
        }
        lab21: {
          var v_11 = base.limit - base.cursor
          lab22: {
            if (!r_mark_sU()) {
              break lab22
            }
            base.bra = base.cursor
            if (!base.slice_del()) {
              return false
            }
            var v_12 = base.limit - base.cursor
            lab23: {
              base.ket = base.cursor
              if (!r_mark_lAr()) {
                base.cursor = base.limit - v_12
                break lab23
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              if (!r_stem_suffix_chain_before_ki()) {
                base.cursor = base.limit - v_12
                break lab23
              }
            }
            break lab21
          }
          base.cursor = base.limit - v_11
          if (!r_mark_lArI()) {
            break lab18
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab24: {
        base.ket = base.cursor
        if (!r_mark_DAn()) {
          break lab24
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_13 = base.limit - base.cursor
        lab25: {
          base.ket = base.cursor
          lab26: {
            var v_14 = base.limit - base.cursor
            lab27: {
              if (!r_mark_possessives()) {
                break lab27
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              var v_15 = base.limit - base.cursor
              lab28: {
                base.ket = base.cursor
                if (!r_mark_lAr()) {
                  base.cursor = base.limit - v_15
                  break lab28
                }
                base.bra = base.cursor
                if (!base.slice_del()) {
                  return false
                }
                if (!r_stem_suffix_chain_before_ki()) {
                  base.cursor = base.limit - v_15
                  break lab28
                }
              }
              break lab26
            }
            base.cursor = base.limit - v_14
            lab29: {
              if (!r_mark_lAr()) {
                break lab29
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              var v_16 = base.limit - base.cursor
              lab30: {
                if (!r_stem_suffix_chain_before_ki()) {
                  base.cursor = base.limit - v_16
                  break lab30
                }
              }
              break lab26
            }
            base.cursor = base.limit - v_14
            if (!r_stem_suffix_chain_before_ki()) {
              base.cursor = base.limit - v_13
              break lab25
            }
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab31: {
        base.ket = base.cursor
        lab32: {
          var v_17 = base.limit - base.cursor
          lab33: {
            if (!r_mark_nUn()) {
              break lab33
            }
            break lab32
          }
          base.cursor = base.limit - v_17
          if (!r_mark_ylA()) {
            break lab31
          }
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_18 = base.limit - base.cursor
        lab34: {
          lab35: {
            var v_19 = base.limit - base.cursor
            lab36: {
              base.ket = base.cursor
              if (!r_mark_lAr()) {
                break lab36
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              if (!r_stem_suffix_chain_before_ki()) {
                break lab36
              }
              break lab35
            }
            base.cursor = base.limit - v_19
            lab37: {
              base.ket = base.cursor
              lab38: {
                var v_20 = base.limit - base.cursor
                lab39: {
                  if (!r_mark_possessives()) {
                    break lab39
                  }
                  break lab38
                }
                base.cursor = base.limit - v_20
                if (!r_mark_sU()) {
                  break lab37
                }
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              var v_21 = base.limit - base.cursor
              lab40: {
                base.ket = base.cursor
                if (!r_mark_lAr()) {
                  base.cursor = base.limit - v_21
                  break lab40
                }
                base.bra = base.cursor
                if (!base.slice_del()) {
                  return false
                }
                if (!r_stem_suffix_chain_before_ki()) {
                  base.cursor = base.limit - v_21
                  break lab40
                }
              }
              break lab35
            }
            base.cursor = base.limit - v_19
            if (!r_stem_suffix_chain_before_ki()) {
              base.cursor = base.limit - v_18
              break lab34
            }
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab41: {
        base.ket = base.cursor
        if (!r_mark_lArI()) {
          break lab41
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab42: {
        if (!r_stem_suffix_chain_before_ki()) {
          break lab42
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      lab43: {
        base.ket = base.cursor
        lab44: {
          var v_22 = base.limit - base.cursor
          lab45: {
            if (!r_mark_DA()) {
              break lab45
            }
            break lab44
          }
          base.cursor = base.limit - v_22
          lab46: {
            if (!r_mark_yU()) {
              break lab46
            }
            break lab44
          }
          base.cursor = base.limit - v_22
          if (!r_mark_yA()) {
            break lab43
          }
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        var v_23 = base.limit - base.cursor
        lab47: {
          base.ket = base.cursor
          lab48: {
            var v_24 = base.limit - base.cursor
            lab49: {
              if (!r_mark_possessives()) {
                break lab49
              }
              base.bra = base.cursor
              if (!base.slice_del()) {
                return false
              }
              var v_25 = base.limit - base.cursor
              lab50: {
                base.ket = base.cursor
                if (!r_mark_lAr()) {
                  base.cursor = base.limit - v_25
                  break lab50
                }
              }
              break lab48
            }
            base.cursor = base.limit - v_24
            if (!r_mark_lAr()) {
              base.cursor = base.limit - v_23
              break lab47
            }
          }
          base.bra = base.cursor
          if (!base.slice_del()) {
            return false
          }
          base.ket = base.cursor
          if (!r_stem_suffix_chain_before_ki()) {
            base.cursor = base.limit - v_23
            break lab47
          }
        }
        break lab0
      }
      base.cursor = base.limit - v_1
      base.ket = base.cursor
      lab51: {
        var v_26 = base.limit - base.cursor
        lab52: {
          if (!r_mark_possessives()) {
            break lab52
          }
          break lab51
        }
        base.cursor = base.limit - v_26
        if (!r_mark_sU()) {
          return false
        }
      }
      base.bra = base.cursor
      if (!base.slice_del()) {
        return false
      }
      var v_27 = base.limit - base.cursor
      lab53: {
        base.ket = base.cursor
        if (!r_mark_lAr()) {
          base.cursor = base.limit - v_27
          break lab53
        }
        base.bra = base.cursor
        if (!base.slice_del()) {
          return false
        }
        if (!r_stem_suffix_chain_before_ki()) {
          base.cursor = base.limit - v_27
          break lab53
        }
      }
    }
    return true
  }
  function r_post_process_last_consonants() {
    var among_var
    base.ket = base.cursor
    among_var = base.find_among_b(a_23)
    if (among_var == 0) {
      return false
    }
    base.bra = base.cursor
    switch (among_var) {
      case 1:
        if (!base.slice_from('p')) {
          return false
        }
        break
      case 2:
        if (!base.slice_from('ç')) {
          return false
        }
        break
      case 3:
        if (!base.slice_from('t')) {
          return false
        }
        break
      case 4:
        if (!base.slice_from('k')) {
          return false
        }
        break
    }
    return true
  }
  function r_append_U_to_stems_ending_with_d_or_g() {
    var v_1 = base.limit - base.cursor
    lab0: {
      var v_2 = base.limit - base.cursor
      lab1: {
        if (!base.eq_s_b('d')) {
          break lab1
        }
        break lab0
      }
      base.cursor = base.limit - v_2
      if (!base.eq_s_b('g')) {
        return false
      }
    }
    base.cursor = base.limit - v_1
    lab2: {
      var v_3 = base.limit - base.cursor
      lab3: {
        var v_4 = base.limit - base.cursor
        golab4: while (true) {
          var v_5 = base.limit - base.cursor
          lab5: {
            if (!base.in_grouping_b(g_vowel, 97, 305)) {
              break lab5
            }
            base.cursor = base.limit - v_5
            break golab4
          }
          base.cursor = base.limit - v_5
          if (base.cursor <= base.limit_backward) {
            break lab3
          }
          base.cursor--
        }
        lab6: {
          var v_6 = base.limit - base.cursor
          lab7: {
            if (!base.eq_s_b('a')) {
              break lab7
            }
            break lab6
          }
          base.cursor = base.limit - v_6
          if (!base.eq_s_b('ı')) {
            break lab3
          }
        }
        base.cursor = base.limit - v_4
        {
          var c1 = base.cursor
          base.insert(base.cursor, base.cursor, 'ı')
          base.cursor = c1
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      lab8: {
        var v_7 = base.limit - base.cursor
        golab9: while (true) {
          var v_8 = base.limit - base.cursor
          lab10: {
            if (!base.in_grouping_b(g_vowel, 97, 305)) {
              break lab10
            }
            base.cursor = base.limit - v_8
            break golab9
          }
          base.cursor = base.limit - v_8
          if (base.cursor <= base.limit_backward) {
            break lab8
          }
          base.cursor--
        }
        lab11: {
          var v_9 = base.limit - base.cursor
          lab12: {
            if (!base.eq_s_b('e')) {
              break lab12
            }
            break lab11
          }
          base.cursor = base.limit - v_9
          if (!base.eq_s_b('i')) {
            break lab8
          }
        }
        base.cursor = base.limit - v_7
        {
          var c2 = base.cursor
          base.insert(base.cursor, base.cursor, 'i')
          base.cursor = c2
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      lab13: {
        var v_10 = base.limit - base.cursor
        golab14: while (true) {
          var v_11 = base.limit - base.cursor
          lab15: {
            if (!base.in_grouping_b(g_vowel, 97, 305)) {
              break lab15
            }
            base.cursor = base.limit - v_11
            break golab14
          }
          base.cursor = base.limit - v_11
          if (base.cursor <= base.limit_backward) {
            break lab13
          }
          base.cursor--
        }
        lab16: {
          var v_12 = base.limit - base.cursor
          lab17: {
            if (!base.eq_s_b('o')) {
              break lab17
            }
            break lab16
          }
          base.cursor = base.limit - v_12
          if (!base.eq_s_b('u')) {
            break lab13
          }
        }
        base.cursor = base.limit - v_10
        {
          var c3 = base.cursor
          base.insert(base.cursor, base.cursor, 'u')
          base.cursor = c3
        }
        break lab2
      }
      base.cursor = base.limit - v_3
      var v_13 = base.limit - base.cursor
      golab18: while (true) {
        var v_14 = base.limit - base.cursor
        lab19: {
          if (!base.in_grouping_b(g_vowel, 97, 305)) {
            break lab19
          }
          base.cursor = base.limit - v_14
          break golab18
        }
        base.cursor = base.limit - v_14
        if (base.cursor <= base.limit_backward) {
          return false
        }
        base.cursor--
      }
      lab20: {
        var v_15 = base.limit - base.cursor
        lab21: {
          if (!base.eq_s_b('ö')) {
            break lab21
          }
          break lab20
        }
        base.cursor = base.limit - v_15
        if (!base.eq_s_b('ü')) {
          return false
        }
      }
      base.cursor = base.limit - v_13
      {
        var c4 = base.cursor
        base.insert(base.cursor, base.cursor, 'ü')
        base.cursor = c4
      }
    }
    return true
  }
  function r_is_reserved_word() {
    if (!base.eq_s_b('ad')) {
      return false
    }
    var v_1 = base.limit - base.cursor
    lab0: {
      if (!base.eq_s_b('soy')) {
        base.cursor = base.limit - v_1
        break lab0
      }
    }
    if (base.cursor > base.limit_backward) {
      return false
    }
    return true
  }
  function r_more_than_one_syllable_word() {
    var v_1 = base.cursor
    {
      var v_2 = 2
      while (true) {
        var v_3 = base.cursor
        lab0: {
          golab1: while (true) {
            lab2: {
              if (!base.in_grouping(g_vowel, 97, 305)) {
                break lab2
              }
              break golab1
            }
            if (base.cursor >= base.limit) {
              break lab0
            }
            base.cursor++
          }
          v_2--
          continue
        }
        base.cursor = v_3
        break
      }
      if (v_2 > 0) {
        return false
      }
    }
    base.cursor = v_1
    return true
  }
  function r_postlude() {
    base.limit_backward = base.cursor
    base.cursor = base.limit
    {
      var v_1 = base.limit - base.cursor
      lab0: {
        if (!r_is_reserved_word()) {
          break lab0
        }
        return false
      }
      base.cursor = base.limit - v_1
    }
    var v_2 = base.limit - base.cursor
    r_append_U_to_stems_ending_with_d_or_g()
    base.cursor = base.limit - v_2
    var v_3 = base.limit - base.cursor
    r_post_process_last_consonants()
    base.cursor = base.limit - v_3
    base.cursor = base.limit_backward
    return true
  }
  this.stem =
    /** @return {boolean} */
    function () {
      if (!r_more_than_one_syllable_word()) {
        return false
      }
      base.limit_backward = base.cursor
      base.cursor = base.limit
      var v_1 = base.limit - base.cursor
      r_stem_nominal_verb_suffixes()
      base.cursor = base.limit - v_1
      if (!B_continue_stemming_noun_suffixes) {
        return false
      }
      var v_2 = base.limit - base.cursor
      r_stem_noun_suffixes()
      base.cursor = base.limit - v_2
      base.cursor = base.limit_backward
      if (!r_postlude()) {
        return false
      }
      return true
    }
  this['stemWord'] = function (word) {
    base.setCurrent(word)
    this.stem()
    return base.getCurrent()
  }
}

const factories = {
  danish: DanishStemmer,
  dutch: DutchStemmer,
  english: EnglishStemmer,
  finnish: FinnishStemmer,
  french: FrenchStemmer,
  german: GermanStemmer,
  hungarian: HungarianStemmer,
  italian: ItalianStemmer,
  norwegian: NorwegianStemmer,
  portuguese: PortugueseStemmer,
  romanian: RomanianStemmer,
  russian: RussianStemmer,
  spanish: SpanishStemmer,
  swedish: SwedishStemmer,
  turkish: TurkishStemmer,
}
const cache = new Map()
/** @param {string} language @param {string} word @returns {string} */
export function stem(language, word) {
  if (language === 'none') return word
  let engine = cache.get(language)
  if (!engine) {
    engine = new factories[language]()
    cache.set(language, engine)
  }
  return engine.stemWord(word)
}
